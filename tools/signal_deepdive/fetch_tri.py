"""Fetch the TWSE total-return index (發行量加權股價報酬指數, MFI94U, public JSON) month by month
into data/tri.parquet. It is the "just buy the index" benchmark for run18. GET only."""
import re, sys, time, requests, pandas as pd, bt

H = {'User-Agent': 'Mozilla/5.0 research-client'}
URL = 'https://www.twse.com.tw/rwd/zh/TAIEX/MFI94U?date={ym}01&response=json'


def fetch(ym):
    for attempt in range(4):
        try:
            j = requests.get(URL.format(ym=ym), headers=H, timeout=60).json()
            if j.get('stat') == 'OK':
                return j['data']
            print('bad stat', ym, j.get('stat'))
        except Exception as ex:
            print('retry', ym, type(ex).__name__)
        time.sleep(10 * (attempt + 1))
    raise RuntimeError(f'fetch failed: {ym}')


if __name__ == '__main__':
    end = sys.argv[1] if len(sys.argv) > 1 else '2026-11'
    rows = []
    for m in pd.period_range('2011-01', end, freq='M'):
        for d, v in (r[:2] for r in fetch(m.strftime('%Y%m'))):
            y, mm, dd = (int(x) for x in re.findall(r'\d+', d))
            rows.append((pd.Timestamp(y + 1911, mm, dd), float(v.replace(',', ''))))
        time.sleep(3)
    df = pd.DataFrame(rows, columns=['d', 'tri']).drop_duplicates('d').sort_values('d')
    df.to_parquet(f'{bt.S}/tri.parquet')
    print(len(df), df.d.min().date(), df.d.max().date(), df.tri.iloc[0], df.tri.iloc[-1])
