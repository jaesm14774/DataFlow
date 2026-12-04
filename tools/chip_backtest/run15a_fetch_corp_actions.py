"""Fetch ex-right/ex-dividend and capital-reduction reference prices (TWSE + TPEx, public JSON)
into data/corp_actions.parquet. factor = reference price / previous close; used by run15 to build
total-return series from the unadjusted 個股成交資訊 prices. GET only."""
import re, time, requests, pandas as pd, bt

H = {'User-Agent': 'Mozilla/5.0 research-client'}
SOURCES = {
    # name: (url template, date col, code col, previous-close col, reference col)
    'twse_ex': ('https://www.twse.com.tw/rwd/zh/exRight/TWT49U?startDate={y}0101&endDate={y}1231&response=json', 0, 1, 3, 4),
    'twse_red': ('https://www.twse.com.tw/rwd/zh/reducation/TWTAUU?startDate={y}0101&endDate={y}1231&response=json', 0, 1, 3, 4),
    'tpex_ex': ('https://www.tpex.org.tw/www/zh-tw/bulletin/exDailyQ?startDate={y}%2F01%2F01&endDate={y}%2F12%2F31&response=json', 0, 1, 3, 4),
    'tpex_red': ('https://www.tpex.org.tw/www/zh-tw/bulletin/revivt?startDate={y}%2F01%2F01&endDate={y}%2F12%2F31&response=json', 0, 1, 3, 4),
}


def roc_date(s):
    g = re.sub(r'\D', '', str(s))
    return pd.Timestamp(int(g[:-4]) + 1911, int(g[-4:-2]), int(g[-2:]))


def num(s):
    try:
        return float(str(s).replace(',', '').strip())
    except ValueError:
        return float('nan')


def fetch(url):
    for attempt in range(4):
        try:
            j = requests.get(url, headers=H, timeout=60).json()
            t = j if 'fields' in j else (j.get('tables') or [j])[0]
            return t.get('data') or []
        except Exception as ex:
            print('retry', url, type(ex).__name__)
            time.sleep(10 * (attempt + 1))
    raise RuntimeError(f'fetch failed: {url}')


if __name__ == '__main__':
    rows = []
    for name, (tpl, di, ci, pi, ri) in SOURCES.items():
        for y in range(2010, 2027):
            data = fetch(tpl.format(y=y))
            got = [(name, roc_date(r[di]), str(r[ci]).strip(), num(r[pi]), num(r[ri])) for r in data]
            if not got and name.endswith('_ex'):
                raise RuntimeError(f'{name} {y}: no ex-right rows, refusing to build a partial file')
            rows += got
            if got:
                print(name, y, len(got), min(g[1] for g in got).date(), max(g[1] for g in got).date())
            else:
                print(name, y, 0)
            time.sleep(3)
    df = pd.DataFrame(rows, columns=['src', 'd', 'code', 'prev', 'ref'])
    df = df[df.code.str.match(r'^[1-9]\d{3}$') & (df.prev > 0) & (df.ref > 0)]
    df['factor'] = df.ref / df.prev
    df = df.drop_duplicates(['src', 'code', 'd'])
    df.to_parquet(f'{bt.S}/corp_actions.parquet')
    print(df.groupby('src').factor.describe().round(3).to_string())
