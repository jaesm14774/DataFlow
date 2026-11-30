import functools
import json
import re

import pandas as pd
import requests


class _AirflowCallbackMixin:
    """Airflow on_failure callback 的共用邏輯。
    子類別需實作 _send(msg, file_path=None)。
    """

    def _send(self, msg, file_path=None):
        raise NotImplementedError

    def _build_callback_msg(self, context, suffix):
        # 失敗的是 context 裡的 task_instance；get_task_instances()[0] 會回傳 DAG 的第一個 task，不一定是失敗的那個
        task_instance = context.get('task_instance') or context['dag_run'].get_task_instances()[0]
        task_label = task_instance.task_id
        map_index = getattr(task_instance, 'map_index', -1)
        if isinstance(map_index, int) and map_index >= 0:
            task_label = f'{task_label}[{map_index}]'  # 動態對應(expand)的 task 要能分辨是哪一個
        return (
            f'run_id : {task_instance.run_id}\n'
            f'dag_id : {task_instance.dag_id}\n'
            f'task_id : {task_label}\n'
            f'operator : {task_instance.operator}\n'
            f'{suffix}'
        )

    @staticmethod
    def _error_summary(context, limit=300):
        """失敗原因（例外型別 + 訊息）；沒有例外時回傳空字串，避免通知只剩「failed」看不出原因。

        網址的 query string 可能帶 API key，一律遮掉再送出。
        """
        exc = context.get('exception')
        if exc is None:
            return ''
        text = f'{type(exc).__name__}: {exc}'.replace('\n', ' ')
        text = re.sub(r"(https?://[^\s?'\"]+)\?[^\s'\")]*", r'\1?<redacted>', text)
        return text if len(text) <= limit else text[:limit] + '…'

    def _safe_send(self, msg):
        """callback 內送通知失敗只記 log，不讓 callback 例外蓋掉原本的任務失敗。"""
        try:
            self._send(msg=msg)
        except Exception as exc:
            print(f'[notify] Discord 通知送出失敗 | {type(exc).__name__}: {exc}')

    def _notify_context(self, context, headline):
        """組訊息並送出；整段包在 try 裡，任何錯誤只記 log，絕不讓 callback 本身 raise。"""
        try:
            reason = self._error_summary(context)
            suffix = headline + (f'\nerror : {reason}' if reason else '')
            self._safe_send(self._build_callback_msg(context, suffix))
        except Exception as exc:
            print(f'[notify] 組裝失敗通知時發生錯誤 | {type(exc).__name__}: {exc}')

    def task_custom_failure_function(self, context):
        ti = context.get('task_instance')
        max_tries = getattr(ti, 'max_tries', 0)
        if isinstance(max_tries, int) and max_tries > 0:
            headline = f'failed !!! （已重試 {max_tries} 次仍失敗，最終失敗）'
        else:
            headline = 'failed !!!'
        self._notify_context(context, headline)

    def task_custom_retry_function(self, context):
        """第一次失敗就通知（之後的重試不重複通知；最終失敗由 failure callback 負責）。"""
        ti = context.get('task_instance')
        # Airflow 2.10 的 try_number 就是「已執行次數」，第一次失敗時為 1
        tries = getattr(ti, 'try_number', 1)
        if isinstance(tries, int) and tries > 1:
            return
        max_tries = getattr(ti, 'max_tries', 0)
        self._notify_context(
            context,
            f'⚠️ 第 1 次執行失敗，排程自動重試中（最多再重試 {max_tries} 次）',
        )


class DiscordNotify(_AirflowCallbackMixin):
    webhook_url = ''

    def _send(self, msg, file_path=None):
        self.notify(msg, file_path)

    def _post(self, msg, file_path=None, embeds=None, params=None):
        """送出 webhook 請求並回傳 requests.Response（網路例外由呼叫端處理）。"""
        payload = {"content": msg}
        if embeds:
            payload["embeds"] = embeds
            payload["allowed_mentions"] = {"parse": []}

        if file_path:
            with open(file_path, 'rb') as file:
                files = {
                    'payload_json': (None, json.dumps(payload, ensure_ascii=False)),
                    'image.png': file,
                }
                return requests.post(
                    self.webhook_url, params=params, files=files, timeout=20,
                )
        if embeds:
            return requests.post(
                self.webhook_url, params=params, json=payload, timeout=20,
            )
        return requests.post(
            self.webhook_url, params=params, data=payload, timeout=20,
        )

    def notify(self, msg, file_path=None, embeds=None):
        response = self._post(msg, file_path, embeds)

        success = response.status_code in [200, 201, 202, 203, 204]
        if success:
            print(f"{'File' if file_path else 'Message'} sent successfully.")
        else:
            print(f"Failed to send the {'file' if file_path else 'message'}.")
            print(response.text)
        return success

    def notify_with_receipt(self, msg, file_path=None, embeds=None):
        """Send a Discord webhook and require the created message identifier."""
        try:
            response = self._post(msg, file_path, embeds, params={"wait": "true"})
        except requests.RequestException as exc:
            print(
                "Discord webhook request outcome is unknown after "
                f"{type(exc).__name__}."
            )
            return {
                "accepted": None,
                "success": False,
                "http_status": None,
                "receipt_id": None,
                "outcome_unknown": True,
                "error_type": type(exc).__name__,
            }

        accepted = response.status_code in [200, 201, 202, 203, 204]
        receipt_id = None
        if accepted:
            try:
                response_payload = response.json()
            except ValueError:
                response_payload = None
            if isinstance(response_payload, dict):
                raw_receipt_id = response_payload.get("id")
                normalized_receipt_id = str(raw_receipt_id or "").strip()
                if normalized_receipt_id.isdigit():
                    receipt_id = normalized_receipt_id

        success = accepted and receipt_id is not None
        if success:
            print("Discord message sent with a platform receipt.")
        elif accepted:
            print("Discord accepted the request but returned no message receipt ID.")
        else:
            print(f"Discord webhook request failed with HTTP {response.status_code}.")
        return {
            "accepted": accepted,
            "success": success,
            "http_status": int(response.status_code),
            "receipt_id": receipt_id,
            "outcome_unknown": response.status_code >= 500,
            "error_type": None,
        }


def discord_notifier(label, token_path=None):
    """依頻道名稱(label)從 Discord token 檔建立 DiscordNotify。

    token_path:未指定時使用 common.config 的預設值；
    stock 模組使用 stock/config 底下的另一份 token 檔，需明確傳入。
    """
    if token_path is None:
        from common.config import discord_token_path as token_path
    tokens = pd.read_csv(token_path, encoding='utf_8_sig', index_col='name')
    notifier = DiscordNotify()
    notifier.webhook_url = tokens.loc[label, 'token']
    return notifier


@functools.lru_cache(maxsize=None)
def _cached_notifier(label, token_path):
    # 一個 DAG 檔會多次呼叫（source_extension 一個檔建 5 個 DAG），快取避免每次 parse 都重讀 token 檔
    return discord_notifier(label, token_path)


def airflow_failure_callbacks(label='程式執行狀態', token_path=None, on_retry=False):
    """回傳可直接展開進 default_args 的告警 callback dict。

    讀不到 token 檔或 label 時回傳空 dict 並印 log（不讓 DAG 匯入失敗，與 stock.collect_process.failure_callback 一致）。
    on_retry=True 時第一次失敗就通知，適合重試間隔長的 DAG；高頻 DAG 維持只通知最終失敗以免洗版。
    """
    try:
        notifier = _cached_notifier(label, token_path)
    except Exception as exc:
        print(f'[notify] 失敗通知未設定: {type(exc).__name__}: {exc}')
        return {}
    callbacks = {'on_failure_callback': notifier.task_custom_failure_function}
    if on_retry:
        callbacks['on_retry_callback'] = notifier.task_custom_retry_function
    return callbacks
