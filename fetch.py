#!/usr/bin/env python3
"""기상청 공공데이터포털 자료를 받아 data/ 폴더에 저장한다 (GitHub Actions에서 실행).

사용: python3 fetch.py now fcst daily backfill
  now      : 전국 관측소 위치의 초단기실황 (지금 기온·습도·바람)  -> data/now.json
  fcst     : 단기예보 (오늘 최고·최저·강수·하늘)                    -> data/fcst.json
  backfill : 관측소별 과거 일자료 전체 (여러 번에 나눠 받아도 이어서 받음) -> data/stn/<번호>.json
  daily    : 최근 10일 일자료로 관측소 파일 갱신 (어제 관측값 추가)
  mid      : 중기예보 (4~10일 뒤 날씨·기온)                     -> data/mid.json
  air      : 에어코리아 미세먼지 (전국 측정소 실시간 + 오늘·내일 예보) -> data/air.json
  fest     : 한국관광공사 축제·행사 (오늘~한 달 뒤, 전국)         -> data/fest.json
  warn     : 기상특보 발효현황 (한파·폭염·호우·대설 주의보/경보)   -> data/warn.json
  eqk      : 국내 지진 (최근 3일)                                  -> data/eqk.json
  road     : 고속도로 휴게소 날씨 (한국도로공사, EX_KEY 필요)       -> data/road.json
  sun      : 해·달 뜨고 지는 시각 (한국천문연구원, 오늘·내일)        -> data/sun.json
  life     : 생활기상지수·꽃가루 (시·도별)                          -> data/life.json
  mt       : 산림청 산악기상 (전국 산악 관측소)                      -> data/mt.json
  shelter  : 한파·무더위 쉼터 (재난안전데이터공유플랫폼, 철에만)     -> data/shelters.json
  press    : 관측소 해면기압과 12·24시간 변화 (API허브, APIHUB_KEY)  -> data/press.json
환경변수: KMA_KEY (공공데이터포털 일반 인증키)
"""
import datetime as dt, json, math, os, re, sys, threading, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

KST = dt.timezone(dt.timedelta(hours=9))
BASE = os.environ.get('KMA_BASE', 'https://apis.data.go.kr/1360000/')
KEY = os.environ.get('KMA_KEY', '').strip()
if '%' in KEY:
    KEY = urllib.parse.unquote(KEY)
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'data')
MAX_CALLS = int(os.environ.get('MAX_CALLS', '9000'))
WORKERS = int(os.environ.get('WORKERS', '6'))
TIME_BUDGET = float(os.environ.get('TIME_BUDGET', '0')) * 60  # 분, 0이면 제한 없음
START = time.time()

ST = [dict(id=a, name=b, lat=c, lon=d) for a, b, c, d in json.loads(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'stations.json'), encoding='utf-8').read())]


def _points():
    """예보를 받을 곳: 관측소 + 관측소에서 4km 넘게 떨어진 시·군 (같은 5km 격자는 한 번만)"""
    try:
        cities = json.loads(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'cities.json'), encoding='utf-8').read())
    except (OSError, ValueError):
        cities = []
    pts = list(ST)

    def km(a, b, c, d):
        x = (d - b) * math.cos(math.radians((a + c) / 2))
        return math.hypot(x, c - a) * 111
    for cid, name, lat, lon in cities:
        if min(km(lat, lon, s['lat'], s['lon']) for s in ST) > 4:
            pts.append(dict(id=cid, name=name, lat=lat, lon=lon))
    return pts

lock = threading.Lock()
calls = 0
stop_reason = None


class Limit(Exception):
    pass


class KmaErr(Exception):
    pass


def now_kst():
    return dt.datetime.now(KST)


def fnum(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return None if abs(x) >= 900 else x


def save(name, obj):
    p = os.path.join(ROOT, name)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = p + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(obj, f, ensure_ascii=False, separators=(',', ':'))
    os.replace(tmp, p)
    base = os.path.basename(name)
    if name.startswith('stn/') and '_' not in base and isinstance(obj, dict) and 'rows' in obj:
        _split_stn(name, obj)


def _write_if_changed(name, obj):
    p = os.path.join(ROOT, name)
    text = json.dumps(obj, ensure_ascii=False, separators=(',', ':'))
    try:
        if open(p, encoding='utf-8').read() == text:
            return
    except OSError:
        pass
    with open(p, 'w', encoding='utf-8') as f:
        f.write(text)


def _split_stn(name, obj):
    """관측소 기록을 둘로 나눈다: 지난해까지(거의 안 바뀜, 휴대폰이 한 번 받아 두고 다시 씀) + 올해(매일 한 줄씩 늘어남, 작음)"""
    y = now_kst().year
    old, new = {}, {}
    for md, lst in (obj.get('rows') or {}).items():
        o = [r for r in lst if r[0] < y]
        n = [r for r in lst if r[0] >= y]
        if o:
            old[md] = o
        if n:
            new[md] = n
    meta = {k: v for k, v in obj.items() if k != 'rows'}
    stem = name[:-5]
    _write_if_changed(stem + '_old.json', dict(meta, y=y, rows=old))
    _write_if_changed(stem + '_new.json', dict(meta, y=y, rows=new))


def mode_split():
    """이미 있는 관측소 기록 파일을 모두 나눈다 (처음 한 번)"""
    d = os.path.join(ROOT, 'stn')
    n = 0
    for f in sorted(os.listdir(d)) if os.path.isdir(d) else []:
        if f.endswith('.json') and '_' not in f:
            obj = load('stn/' + f)
            if obj and 'rows' in obj:
                _split_stn('stn/' + f, obj)
                n += 1
    print(f'관측소 기록 나누기: {n}곳')


def load(name, default=None):
    try:
        with open(os.path.join(ROOT, name), encoding='utf-8') as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def get(path, params):
    """기상청 API 호출. (items, totalCount) 를 돌려준다."""
    global calls, stop_reason
    q = dict(params)
    q['serviceKey'] = KEY
    q.setdefault('dataType', 'JSON')
    q = {k: v for k, v in q.items() if v is not None}   # dataType=None: 그 값을 받지 않는 서비스(관광공사)
    url = (path if path.startswith('http') else BASE + path) + '?' + urllib.parse.urlencode(q)
    for i in range(4):
        with lock:
            if stop_reason:
                raise Limit(stop_reason)
            if TIME_BUDGET and time.time() - START > TIME_BUDGET:
                stop_reason = '이번 실행 시간 한도에 닿아서 다음 실행 때 이어서 받아요'
                raise Limit(stop_reason)
            if calls >= MAX_CALLS:
                stop_reason = f'이번 실행의 호출 수({MAX_CALLS})를 다 썼어요'
                raise Limit(stop_reason)
            calls += 1
        try:
            with urllib.request.urlopen(url, timeout=40) as r:
                text = r.read().decode('utf-8', 'replace')
        except Exception as e:  # 네트워크 오류는 잠시 쉬고 다시
            if i == 3:
                raise KmaErr(f'접속 실패: {e}')
            time.sleep(3 * (i + 1))
            continue
        try:
            j = json.loads(text)
        except ValueError:
            if 'LIMITED_NUMBER' in text:
                with lock:
                    stop_reason = '오늘 기상청 호출 한도를 다 썼어요'
                raise Limit(stop_reason)
            if 'ACCESS_DENIED' in text:
                raise KmaErr('이 서비스에 활용신청이 안 되어 있어요 (SERVICE_ACCESS_DENIED)')
            if 'SERVICE_KEY' in text:
                with lock:
                    stop_reason = '인증키 오류: ' + text[:300]
                raise Limit(stop_reason)
            if i < 3:
                time.sleep(3 * (i + 1))
                continue
            raise KmaErr('알 수 없는 응답: ' + text[:300])
        h = (j.get('response') or {}).get('header') or j   # 응답 머리가 맨 위에 오는 서비스도 있다
        code = h.get('resultCode')
        if code is not None:
            code = str(code)
        if code in ('00', '0000'):
            body = j['response'].get('body') or {}
            items = body.get('items')
            if isinstance(items, dict):
                items = items.get('item', [])
            if isinstance(items, dict):
                items = [items]
            if not isinstance(items, list):
                items = []
            return items, int(body.get('totalCount') or len(items))
        if code == '03':
            return [], 0
        if code in ('10', '11', '12'):
            raise KmaErr(f'{code} {h.get("resultMsg")}')
        if code == '22':
            with lock:
                stop_reason = '오늘 기상청 호출 한도를 다 썼어요'
            raise Limit(stop_reason)
        if code == '20':
            raise KmaErr('이 서비스에 활용신청이 안 되어 있어요 (SERVICE_ACCESS_DENIED)')
        if code in ('30', '31', '32'):
            with lock:
                stop_reason = f'인증키 오류 {code} {h.get("resultMsg")}'
            raise Limit(stop_reason)
        if i < 3:
            time.sleep(3 * (i + 1))
            continue
        raise KmaErr(f'{code} {h.get("resultMsg")} / 응답: {text[:200]}')
    raise KmaErr('응답 없음')


def to_xy(lat, lon):
    R = math.pi / 180
    re_, s1, s2, olon, olat = 6371.00877 / 5, 30 * R, 60 * R, 126 * R, 38 * R
    sn = math.log(math.cos(s1) / math.cos(s2)) / math.log(math.tan(math.pi * .25 + s2 * .5) / math.tan(math.pi * .25 + s1 * .5))
    sf = math.tan(math.pi * .25 + s1 * .5) ** sn * math.cos(s1) / sn
    ro = re_ * sf / math.tan(math.pi * .25 + olat * .5) ** sn
    ra = re_ * sf / math.tan(math.pi * .25 + lat * R * .5) ** sn
    th = lon * R - olon
    if th > math.pi:
        th -= 2 * math.pi
    if th < -math.pi:
        th += 2 * math.pi
    th *= sn
    return int(math.floor(ra * math.sin(th) + 43 + .5)), int(math.floor(ro - ra * math.cos(th) + 136 + .5))


def _dedupe(pts):
    seen, out = set(), []
    for p in pts:
        g = to_xy(p['lat'], p['lon'])
        if isinstance(p['id'], str) and g in seen:
            continue
        seen.add(g)
        out.append(p)
    return out


PTS = _dedupe(_points())
PTS_POS = {p['id']: [p['lat'], p['lon']] for p in PTS if isinstance(p['id'], str)}


def run_all(fn, items):
    out = {}
    with ThreadPoolExecutor(WORKERS) as ex:
        for k, v in zip(items, ex.map(lambda s: safe(fn, s), items)):
            out[k['id']] = v
    return out


def safe(fn, s):
    try:
        return fn(s)
    except Limit:
        return None
    except KmaErr as e:
        print(f'  {s["name"]}({s["id"]}): {e}')
        return None


# ---------------- 실황 ----------------
def mode_now():
    n = now_kst()
    base = (n - dt.timedelta(minutes=10)).replace(minute=0, second=0, microsecond=0)
    old_now = (load('now.json', {}) or {}).get('st', {})
    skip_nc = os.environ.get('SKIP_NC') == '1'

    def one(s):
        nx, ny = to_xy(s['lat'], s['lon'])
        b = base
        for _ in range(3):
            items, _ = get('VilageFcstInfoService_2.0/getUltraSrtNcst', dict(pageNo=1, numOfRows=20, base_date=b.strftime('%Y%m%d'), base_time=b.strftime('%H00'), nx=nx, ny=ny))
            if items:
                d = {i['category']: fnum(i.get('obsrValue')) for i in items}
                out = dict(t=d.get('T1H'), hum=d.get('REH'), wind=d.get('WSD'), rn1=d.get('RN1'), pty=d.get('PTY'), base=b.strftime('%H:00'))
                prev_nc = (old_now.get(str(s['id'])) or {}).get('nc') or {}
                out['nc'] = prev_nc if skip_nc and prev_nc else nowcast(nx, ny)
                return out
            b -= dt.timedelta(hours=1)
        return None

    def nowcast(nx, ny):
        # 초단기예보: 매시 30분 발표, 앞으로 6시간 (빗방울·뇌전까지 나옴)
        b = n - dt.timedelta(minutes=15)
        b = b.replace(minute=30, second=0, microsecond=0) if b.minute >= 30 else (b - dt.timedelta(hours=1)).replace(minute=30, second=0, microsecond=0)
        for _ in range(2):
            try:
                items, _ = get('VilageFcstInfoService_2.0/getUltraSrtFcst', dict(pageNo=1, numOfRows=60, base_date=b.strftime('%Y%m%d'), base_time=b.strftime('%H%M'), nx=nx, ny=ny))
            except KmaErr:
                items = []
            if items:
                nc = {}
                for i in items:
                    k = i['fcstDate'] + i['fcstTime']
                    c = {'T1H': 'tmp', 'SKY': 'sky', 'PTY': 'pty', 'LGT': 'lgt', 'RN1': 'pcp'}.get(i['category'])
                    if c:
                        nc.setdefault(k, {})[c] = pcp(i.get('fcstValue')) if c == 'pcp' else fnum(i.get('fcstValue'))
                return nc
            b -= dt.timedelta(hours=1)
        return {}

    res = run_all(one, PTS)
    got = {str(k): v for k, v in res.items() if v}
    if not got:
        print('실황: 받은 곳이 없어 저장하지 않았어요')
        return
    old = load('now.json', {}) or {}
    for k, v in (old.get('st') or {}).items():  # 이번에 못 받은 곳은 이전 값 유지
        got.setdefault(k, v)
    save('now.json', dict(updated=n.strftime('%Y-%m-%dT%H:%M'), st=got, pts=PTS_POS))
    print(f'실황: {sum(1 for v in res.values() if v)}/{len(PTS)}곳')


# ---------------- 단기예보 ----------------
def pcp(v):
    v = str(v or '')
    if not v or '없음' in v:
        return 0.0
    num = ''.join(ch if (ch.isdigit() or ch == '.') else ' ' for ch in v).split()
    if not num:
        return 0.0
    x = float(num[0])
    return x / 2 if '미만' in v else x


SKYN = {1: '맑음', 3: '구름많음', 4: '흐림'}
PTYN = {1: '비', 2: '비/눈', 3: '눈', 4: '소나기', 5: '빗방울', 6: '빗방울/눈날림', 7: '눈날림'}


def wf_text(sky, pty):
    if pty:
        p = PTYN.get(pty, '비')
        return {4: '흐리고 ', 3: '구름많고 '}.get(sky, '') + p
    return SKYN.get(sky, '')


def summarize(hours, tmx, tmn):
    temps = [h['tmp'] for h in hours.values() if h.get('tmp') is not None]
    day = [h for t, h in hours.items() if '0600' <= t <= '1800'] or list(hours.values())
    skies = [int(h['sky']) for h in day if h.get('sky') is not None]
    ptys = [int(h['pty']) for h in day if h.get('pty')]
    sky = max(set(skies), key=skies.count) if skies else None
    pty = max(set(ptys), key=ptys.count) if ptys else 0
    pops = [h['pop'] for h in hours.values() if h.get('pop') is not None]
    return dict(tmax=tmx if tmx is not None else (max(temps) if temps else None),
                tmin=tmn if tmn is not None else (min(temps) if temps else None),
                pop=max(pops) if pops else None,
                prcp=round(sum(h.get('pcp', 0) or 0 for h in hours.values()), 1),
                snow=round(sum(h.get('sno', 0) or 0 for h in hours.values()), 1),
                wf=wf_text(sky, pty))


KEYS = dict(TMP='tmp', SKY='sky', PTY='pty', POP='pop', WSD='wsd', REH='reh')


def mode_fcst():
    n = now_kst()
    cands = []
    for back in (0, 1):
        day = (n - dt.timedelta(days=back)).date()
        for h in (23, 20, 17, 14, 11, 8, 5, 2):
            t = dt.datetime(day.year, day.month, day.day, h, 15, tzinfo=KST)
            if t <= n:
                cands.append(t)
    base = max(cands)
    today = n.strftime('%Y%m%d')
    old = load('fcst.json', {}) or {}
    oldst = old.get('st', {}) if old.get('date') == today else {}

    def one(s):
        nx, ny = to_xy(s['lat'], s['lon'])
        items, _ = get('VilageFcstInfoService_2.0/getVilageFcst', dict(pageNo=1, numOfRows=2000, base_date=base.strftime('%Y%m%d'), base_time=base.strftime('%H00'), nx=nx, ny=ny))
        items = [i for i in items if i.get('fcstDate', '') >= today]
        if not items:
            return None
        prev = oldst.get(str(s['id'])) or {}
        if prev.get('tmin') is None and not any(i['category'] == 'TMN' and i['fcstDate'] == today for i in items) and n.hour >= 3:
            # 오늘 아침 최저기온(TMN)은 02시 발표에만 있어서, 처음 받을 때는 02시 발표를 한 번 더 받는다
            early, _ = get('VilageFcstInfoService_2.0/getVilageFcst', dict(pageNo=1, numOfRows=2000, base_date=today, base_time='0200', nx=nx, ny=ny))
            later = {(i['fcstDate'], i['category'], i['fcstTime']) for i in items}
            items = [i for i in early if i.get('fcstDate') == today and (i['fcstDate'], i['category'], i['fcstTime']) not in later] + items
        hours_by, tmx, tmn = {}, {}, {}
        for i in items:
            d, c, t, v = i['fcstDate'], i['category'], i['fcstTime'], i.get('fcstValue')
            hr = hours_by.setdefault(d, {}).setdefault(t, {})
            if c in KEYS:
                hr[KEYS[c]] = fnum(v)
            elif c == 'PCP':
                hr['pcp'] = pcp(v)
            elif c == 'SNO':
                hr['sno'] = pcp(v)
            elif c == 'TMX':
                tmx[d] = fnum(v)
            elif c == 'TMN':
                tmn[d] = fnum(v)
        hours = {k: dict(v) for k, v in (prev.get('hours') or {}).items()}
        for t, h in hours_by.get(today, {}).items():
            hours.setdefault(t, {}).update(h)
        tmax = tmx.get(today, prev.get('tmax'))
        tmin = tmn.get(today, prev.get('tmin'))
        days = {d: summarize(hb, tmx.get(d), tmn.get(d)) for d, hb in hours_by.items() if d != today}
        if hours:
            days[today] = summarize(hours, tmax, tmin)
            tmax, tmin = days[today]['tmax'], days[today]['tmin']
        tomorrow = (n + dt.timedelta(days=1)).strftime('%Y%m%d')
        tmr = {t: {k: v for k, v in h.items() if k in ('tmp', 'sky', 'pty', 'pop', 'pcp', 'wsd', 'reh')} for t, h in hours_by.get(tomorrow, {}).items()}
        return dict(tmax=tmax, tmin=tmin, prcp=days.get(today, {}).get('prcp', 0), snow=days.get(today, {}).get('snow', 0), hours=hours, tmr=tmr, days=days)

    res = run_all(one, PTS)
    st = {str(k): v for k, v in res.items() if v}
    if not st and not oldst:
        print('단기예보: 받은 곳이 없어 저장하지 않았어요')
        return
    for k, v in oldst.items():
        st.setdefault(k, v)
    save('fcst.json', dict(date=today, base=base.strftime('%Y-%m-%dT%H:00'), updated=n.strftime('%Y-%m-%dT%H:%M'), st=st, pts=PTS_POS))
    print(f'단기예보({base:%m-%d %H}시 발표): {sum(1 for v in res.values() if v)}/{len(PTS)}곳')


# ---------------- 중기예보 (4~10일 뒤) ----------------
# 도시: 이름, 위도, 경도, 중기기온 구역코드, 중기육상 구역코드
MID = [('서울', 37.57, 126.97, '11B10101', '11B00000'), ('인천', 37.48, 126.62, '11B20201', '11B00000'), ('수원', 37.27, 126.99, '11B20601', '11B00000'),
       ('백령도', 37.97, 124.63, '11A00101', '11B00000'), ('춘천', 37.90, 127.74, '11D10301', '11D10000'), ('원주', 37.34, 127.95, '11D10401', '11D10000'),
       ('강릉', 37.75, 128.89, '11D20501', '11D20000'), ('청주', 36.64, 127.44, '11C10301', '11C10000'), ('대전', 36.37, 127.37, '11C20401', '11C20000'),
       ('서산', 36.78, 126.49, '11C20101', '11C20000'), ('전주', 35.84, 127.12, '11F10201', '11F10000'), ('광주', 35.17, 126.89, '11F20501', '11F20000'),
       ('목포', 34.82, 126.38, '21F20801', '11F20000'), ('여수', 34.74, 127.74, '11F20401', '11F20000'), ('대구', 35.88, 128.65, '11H10701', '11H10000'),
       ('안동', 36.57, 128.71, '11H10501', '11H10000'), ('포항', 36.03, 129.38, '11H10201', '11H10000'), ('울릉도', 37.48, 130.90, '11E00101', '11H10000'),
       ('부산', 35.10, 129.03, '11H20201', '11H20000'), ('울산', 35.58, 129.33, '11H20101', '11H20000'), ('창원', 35.17, 128.57, '11H20301', '11H20000'),
       ('제주', 33.51, 126.53, '11G00201', '11G00000'), ('서귀포', 33.25, 126.57, '11G00401', '11G00000')]


def near_city(s):
    return min(MID, key=lambda c: ((c[1] - s['lat']) ** 2 + ((c[2] - s['lon']) * math.cos(math.radians(s['lat']))) ** 2))


def mode_mid():
    # 2026-11-26부터 중기예보는 하루 한 번(18시)만 발표된다. 최근 24시간 자료만 주므로
    # 오늘 18시 발표분(18:10 이후) → 어제 18시 발표분 순서로 자료가 있는 것을 쓴다.
    n = now_kst()
    cands = []
    if n.hour * 60 + n.minute >= 18 * 60 + 10:
        cands.append(n.replace(hour=18, minute=0, second=0, microsecond=0))
    cands.append((n - dt.timedelta(days=1)).replace(hour=18, minute=0, second=0, microsecond=0))
    tm = None
    for c in cands:
        try:
            items, _ = get('MidFcstInfoService/getMidTa', dict(pageNo=1, numOfRows=10, regId=MID[0][3], tmFc=c.strftime('%Y%m%d%H00')))
        except KmaErr as e:
            print(f'  중기예보 {c:%m-%d %H}시 발표 확인 실패: {e}')
            items = []
        if items:
            tm = c
            break
        print(f'  중기예보 {c:%m-%d %H}시 발표: 자료 없음')
    if tm is None:
        print('중기예보: 최근 발표분을 찾지 못했어요')
        return
    tmfc = tm.strftime('%Y%m%d%H00')
    base = tm.date()

    def one_item(op, reg):
        try:
            items, _ = get('MidFcstInfoService/' + op, dict(pageNo=1, numOfRows=10, regId=reg, tmFc=tmfc))
        except KmaErr as e:
            print(f'  중기예보 {reg}: {e}')
            return None
        return items[0] if items else None

    with ThreadPoolExecutor(WORKERS) as ex:
        ta = dict(zip([c[3] for c in MID], ex.map(lambda c: one_item('getMidTa', c[3]), MID)))
        lands = sorted({c[4] for c in MID})
        land = dict(zip(lands, ex.map(lambda r: one_item('getMidLandFcst', r), lands)))
    city_days = {}
    for c in MID:
        t, l, days = ta.get(c[3]) or {}, land.get(c[4]) or {}, {}
        for k in range(3, 11):
            d = (base + dt.timedelta(days=k)).strftime('%Y%m%d')
            pa, pp, p1 = fnum(l.get(f'rnSt{k}Am')), fnum(l.get(f'rnSt{k}Pm')), fnum(l.get(f'rnSt{k}'))
            pops = [x for x in (pa, pp, p1) if x is not None]
            wf = l.get(f'wf{k}Pm') or l.get(f'wf{k}') or l.get(f'wf{k}Am') or ''
            rec = dict(tmax=fnum(t.get(f'taMax{k}')), tmin=fnum(t.get(f'taMin{k}')), pop=max(pops) if pops else None,
                       wf=wf, wfAm=l.get(f'wf{k}Am') or '', wfPm=l.get(f'wf{k}Pm') or '')
            if rec['tmax'] is not None or rec['wf']:
                days[d] = rec
        city_days[c[0]] = days
    ok = sum(1 for v in city_days.values() if v)
    if not ok:
        print('중기예보: 받은 곳이 없어요 (활용신청을 확인해 주세요)')
        return
    st = {}
    for s in ST:
        c = near_city(s)
        st[str(s['id'])] = dict(city=c[0], days=city_days[c[0]])
    save('mid.json', dict(tmFc=tm.strftime('%Y-%m-%dT%H:00'), updated=n.strftime('%Y-%m-%dT%H:%M'), st=st))
    print(f'중기예보({tm:%m-%d %H}시 발표): {ok}/{len(MID)}개 도시')


# ---------------- 관측소 일자료 ----------------
ASOS = 'AsosDalyInfoService/getWthrDataList'


def rec(it):
    return [fnum(it.get('maxTa')), fnum(it.get('minTa')), fnum(it.get('avgTa')), fnum(it.get('sumRn')) or 0.0,
            fnum(it.get('ddMefs')) or 0.0, fnum(it.get('maxWs'))]


def asos_range(sid, start, end):
    """start~end(YYYYMMDD) 일자료를 {YYYYMMDD: rec}로."""
    out, page = {}, 1
    while True:
        items, total = get(ASOS, dict(pageNo=page, numOfRows=999, dataCd='ASOS', dateCd='DAY', startDt=start, endDt=end, stnIds=sid))
        for it in items:
            d = str(it.get('tm', '')).replace('-', '')
            if len(d) == 8:
                r = rec(it)
                if r[0] is not None or r[1] is not None:
                    out[d] = r
        if not items or page * 999 >= total:
            return out
        page += 1


def write_station(s, flat):
    rows = {}
    for d in sorted(flat):
        rows.setdefault(d[4:], []).append([int(d[:4])] + flat[d])
    days = sorted(flat)
    save(f'stn/{s["id"]}.json', dict(id=s['id'], name=s['name'], first=days[0] if days else None, last=days[-1] if days else None, rows=rows))


def read_station(sid):
    S = load(f'stn/{sid}.json')
    if not S:
        return None
    flat = {}
    for md, arr in S['rows'].items():
        for a in arr:
            flat[f'{a[0]:04d}{md}'] = a[1:]
    return flat


def mode_backfill():
    state = load('backfill.json', {'done': {}}) or {'done': {}}
    yest = (now_kst() - dt.timedelta(days=1)).date()
    # 예전 실행에서 이미 다 받아 저장한 관측소 파일이 있으면 다시 받지 않는다
    recent = (yest - dt.timedelta(days=10)).strftime('%Y%m%d')
    for s in ST:
        k = str(s['id'])
        if k not in state['done']:
            S = load(f'stn/{k}.json')
            if S and (S.get('last') or '') >= recent:
                state['done'][k] = S['last']
    save('backfill.json', state)
    todo = [s for s in ST if str(s['id']) not in state['done']]
    if not todo:
        return
    print(f'과거 기록: 남은 관측소 {len(todo)}곳')

    def one(s):
        part = load(f'tmp/{s["id"]}.json', {'next': 1900, 'rows': {}})
        y = part['next']
        try:
            while y <= yest.year:
                end = min(dt.date(y + 9, 12, 31), yest)
                part['rows'].update(asos_range(s['id'], f'{y}0101', end.strftime('%Y%m%d')))
                y += 10
                part['next'] = y
        except (Limit, KmaErr) as e:
            save(f'tmp/{s["id"]}.json', part)
            if isinstance(e, KmaErr):
                print(f'  {s["name"]}: {e} (다음에 이어서 받아요)')
            return False
        if part['rows']:
            write_station(s, part['rows'])
        p = os.path.join(ROOT, 'tmp', f'{s["id"]}.json')
        if os.path.exists(p):
            os.remove(p)
        with lock:
            state['done'][str(s['id'])] = yest.strftime('%Y%m%d')
            save('backfill.json', state)
        print(f'  {s["name"]}: {len(part["rows"])}일 저장')
        return True

    with ThreadPoolExecutor(WORKERS) as ex:
        list(ex.map(one, todo))
    save('backfill.json', state)
    print(f'과거 기록: 완료 {len(state["done"])}/{len(ST)}곳')


def mode_daily():
    state = load('backfill.json', {'done': {}}) or {'done': {}}
    n = now_kst().date()
    start, end = (n - dt.timedelta(days=10)).strftime('%Y%m%d'), (n - dt.timedelta(days=1)).strftime('%Y%m%d')
    ready = [s for s in ST if str(s['id']) in state['done']]

    def one(s):
        new = asos_range(s['id'], start, end)
        if not new:
            return 0
        flat = read_station(s['id']) or {}
        flat.update(new)
        write_station(s, flat)
        return len(new)

    res = run_all(one, ready)
    print(f'어제 관측값: {sum(1 for v in res.values() if v)}/{len(ready)}곳 갱신')

AIR = 'https://apis.data.go.kr/B552584/'


def gnum(v):
    try:
        x = int(float(v))
    except (TypeError, ValueError):
        return None
    return x if 1 <= x <= 4 else None


def air_stations():
    """측정소 위치 (일주일에 한 번만 새로 받는다)"""
    old = load('airstn.json')
    today = now_kst().strftime('%Y%m%d')
    if old and old.get('list') and old.get('date', '') > (now_kst() - dt.timedelta(days=7)).strftime('%Y%m%d'):
        return old['list']
    items, _ = get(AIR + 'MsrstnInfoInqireSvc/getMsrstnList', dict(returnType='json', numOfRows=1000, pageNo=1))
    out = []
    for it in items:
        a, b = fnum(it.get('dmX')), fnum(it.get('dmY'))
        if a is None or b is None:
            continue
        lat, lon = (a, b) if a < b else (b, a)      # 위도(33~39)가 경도(124~132)보다 작다
        if not (32 < lat < 40 and 123 < lon < 133):
            continue
        sido = (it.get('addr') or '').split(' ')[0]
        out.append([it.get('stationName'), sido, round(lat, 4), round(lon, 4)])
    if out:
        save('airstn.json', dict(date=today, list=out))
        return out
    return (old or {}).get('list') or []


SIDO = {'서울특별시': '서울', '부산광역시': '부산', '대구광역시': '대구', '인천광역시': '인천', '광주광역시': '광주', '대전광역시': '대전',
        '울산광역시': '울산', '세종특별자치시': '세종', '경기도': '경기', '강원특별자치도': '강원', '강원도': '강원', '충청북도': '충북',
        '충청남도': '충남', '전북특별자치도': '전북', '전라북도': '전북', '전라남도': '전남', '경상북도': '경북', '경상남도': '경남',
        '제주특별자치도': '제주'}


def mode_air():
    """에어코리아: 전국 측정소 실시간 미세먼지 + 오늘·내일 예보 등급 (호출 3~4번)"""
    global stop_reason
    keep = stop_reason
    try:
        stns = air_stations()
        pos = {}
        for name, addr_sido, lat, lon in stns:
            pos[(SIDO.get(addr_sido, addr_sido), name)] = (lat, lon)
            pos.setdefault(('', name), (lat, lon))
        items, _ = get(AIR + 'ArpltnInforInqireSvc/getCtprvnRltmMesureDnsty',
                       dict(returnType='json', numOfRows=1000, pageNo=1, sidoName='전국', ver='1.0'))
        rows, tm = [], ''
        for it in items:
            name, sido = it.get('stationName'), it.get('sidoName') or ''
            ll = pos.get((sido, name)) or pos.get(('', name))
            if not ll:
                continue
            p10, p25 = fnum(it.get('pm10Value')), fnum(it.get('pm25Value'))
            if p10 is None and p25 is None:
                continue
            tm = max(tm, it.get('dataTime') or '')
            rows.append([name, sido, ll[0], ll[1], p10, p25,
                         gnum(it.get('pm10Grade1h')) or gnum(it.get('pm10Grade')),
                         gnum(it.get('pm25Grade1h')) or gnum(it.get('pm25Grade'))])
        # 예보: 오늘 발표분 중 가장 최근 것에서 오늘·내일 시도별 등급
        fc = {}
        day = now_kst().strftime('%Y-%m-%d')
        for code in ('PM10', 'PM25'):
            try:
                its, _ = get(AIR + 'ArpltnInforInqireSvc/getMinuDustFrcstDspth',
                             dict(returnType='json', numOfRows=100, pageNo=1, searchDate=day, InformCode=code))
            except KmaErr as e:
                print('미세먼지 예보 못 받음:', e)
                continue
            its = sorted(its, key=lambda x: x.get('dataTime') or '', reverse=True)
            for it in its:
                d = (it.get('informData') or '').replace('-', '')
                if not d or (d in fc and code in fc[d]):
                    continue
                g = {}
                for part in (it.get('informGrade') or '').split(','):
                    if ':' in part:
                        k, v = part.split(':', 1)
                        g[k.strip()] = v.strip()
                if g:
                    fc.setdefault(d, {})[code] = g
        if rows:
            save('air.json', dict(time=tm, updated=now_kst().strftime('%Y-%m-%d %H:%M'), st=rows, fc=fc))
            print(f'미세먼지: 측정소 {len(rows)}곳, 예보 {len(fc)}일')
        else:
            print('미세먼지: 받은 측정값 없음')
    except (KmaErr, Limit) as e:
        print('미세먼지 자료 못 받음:', e)
    finally:
        stop_reason = keep   # 미세먼지 쪽 문제로 날씨 자료 받기가 멈추지 않게



TOUR = 'https://apis.data.go.kr/B551011/KorService2/searchFestival2'


def mode_fest():
    """한국관광공사: 지금 열리고 있거나 한 달 안에 열리는 전국 축제·행사 (하루 한 번, 호출 2~5번)"""
    global stop_reason
    keep = stop_reason
    try:
        now = now_kst()
        today = now.strftime('%Y%m%d')
        until = (now + dt.timedelta(days=31)).strftime('%Y%m%d')
        since = (now - dt.timedelta(days=90)).strftime('%Y%m%d')   # 이미 시작해서 진행 중인 행사도 넣으려고
        out, seen, page = [], set(), 1
        while page <= 8:
            items, total = get(TOUR, dict(_type='json', dataType=None, MobileOS='ETC', MobileApp='HaneulIlgi', numOfRows=500, pageNo=page,
                                          arrange='A', eventStartDate=since))
            for it in items:
                cid = str(it.get('contentid') or '')
                st, en = str(it.get('eventstartdate') or ''), str(it.get('eventenddate') or '')
                lat, lon = fnum(it.get('mapy')), fnum(it.get('mapx'))
                if not cid or cid in seen or len(st) != 8 or lat is None or lon is None:
                    continue
                if not en or len(en) != 8:
                    en = st
                if en < today or st > until:
                    continue
                if not (32 < lat < 40 and 123 < lon < 133):
                    continue
                seen.add(cid)
                addr = ' '.join((it.get('addr1') or '').split()[:3])
                out.append([(it.get('title') or '').strip(), st, en, round(lat, 4), round(lon, 4), addr, cid])
            if page * 500 >= total or not items:
                break
            page += 1
        out.sort(key=lambda r: (r[1], r[0]))
        if out or not load('fest.json'):
            save('fest.json', dict(updated=now.strftime('%Y-%m-%d %H:%M'), list=out))
        print(f'축제·행사: {len(out)}개')
    except (KmaErr, Limit) as e:
        print('축제 자료 못 받음:', e)
    finally:
        stop_reason = keep



# ---------------- 기상특보 ----------------
def parse_warn(text):
    """'o 한파주의보 : 경상북도(경산, 청도), 대구, 서울(동남권)' -> [(특보, 상위지역, 하위지역 또는 '')]"""
    lines, cur = [], ''
    for ln in (text or '').replace('\r', '').split('\n'):
        ln = ln.strip()
        if ln.startswith('o ') or ln.startswith('o\t') or ln.startswith('ㅇ'):
            if cur:
                lines.append(cur)
            cur = ln[1:].strip()
        elif ln and cur:
            cur += ' ' + ln
    if cur:
        lines.append(cur)
    out = []
    for ln in lines:
        if ':' not in ln:
            continue
        kind, areas = ln.split(':', 1)
        kind = kind.strip()
        if not kind.endswith(('주의보', '경보')):
            continue
        depth, tok, top = 0, '', ''
        entries = []
        for ch in areas + ',':
            if ch == '(':
                depth += 1
                if depth == 1:
                    top, tok = tok.strip(), ''
                    continue
            elif ch == ')':
                depth -= 1
                if depth == 0:
                    if tok.strip():
                        entries.append((top, tok.strip()))
                    tok, top = '', ''
                    continue
            if ch == ',' and depth <= 1:
                t = tok.strip()
                if t:
                    entries.append((top, t) if depth == 1 else (t, ''))
                tok = ''
                continue
            tok += ch
        for top, sub in entries:
            out.append((kind, top, sub))
    return out


def mode_warn():
    """기상특보 발효현황 (호출 1번)"""
    global stop_reason
    keep = stop_reason
    try:
        items, _ = get('WthrWrnInfoService/getPwnStatus', dict(pageNo=1, numOfRows=10))
        it = items[0] if items else {}
        rows = parse_warn(it.get('t6') or '')
        save('warn.json', dict(tm=str(it.get('tmFc') or ''), ef=str(it.get('tmEf') or ''), list=rows))
        print(f'기상특보: {len(rows)}곳 발효 중')
    except (KmaErr, Limit) as e:
        print('기상특보 못 받음:', e)
    finally:
        stop_reason = keep


def _short(name):
    n = name.replace(' ', '')
    for suf in ('특별자치시', '특별자치도', '특별시', '광역시', '시', '군'):
        if n.endswith(suf) and len(n) - len(suf) >= 2:
            return n[:-len(suf)]
    return n


PROV = {'경기': '경기', '강원': '강원', '경남': '경상남', '경북': '경상북', '전남': '전라남', '전북': '전', '충남': '충청남', '충북': '충청북'}


def warns_for(names, rows):
    """지점 이름들(예: '경산시', '경기 광주시')에 걸린 특보 목록"""
    got = {}
    for name in names:
        prov = ''
        if ' ' in name:
            prov, name = name.split(' ', 1)
        metro = name.endswith(('광역시', '특별시', '특별자치시'))
        n = _short(name)
        for kind, top, sub in rows:
            if kind.startswith('풍랑') or '바다' in top or '바다' in sub:
                continue   # 바다 특보는 동네 날씨에 넣지 않는다
            if sub:
                if metro:
                    hit = _short(top) == n
                else:
                    hit = sub.startswith(n) and (not prov or top.startswith(PROV.get(prov, prov))) or _short(top) == n
            else:
                hit = _short(top) == n and (metro or not prov)
            if hit:
                rest = sub[len(n):] if sub.startswith(n) else ''
                rest = rest.lstrip('시군').replace('평지', '')
                if rest.startswith('.') or rest.startswith('·'):
                    rest = ''
                got.setdefault(kind, set()).add(rest)
    out = []
    for kind, rests in got.items():
        rests.discard(None)
        one = next(iter(rests)) if len(rests) == 1 else ''
        out.append(kind + (f'({one})' if one else ''))   # 일부 지역만 걸리면 '대설경보(산지)'처럼
    order = lambda k: (0 if k.split('(')[0].endswith('경보') and not k.split('(')[0].endswith('주의보') else 1)
    return sorted(out, key=order)


# ---------------- 지진 ----------------
def mode_eqk():
    """기상청 지진정보: 최근 3일 국내 지진 (호출 1번). 실시간 경보가 아니라 기록 안내용"""
    global stop_reason
    keep = stop_reason
    try:
        n = now_kst()
        items, _ = get('EqkInfoService/getEqkMsg', dict(pageNo=1, numOfRows=100, fromTmFc=(n - dt.timedelta(days=2)).strftime('%Y%m%d'),
                                                        toTmFc=n.strftime('%Y%m%d')))
        best = {}
        rank = {'3': 3, '5': 4, '13': 2, '14': 1, '11': 0}   # 확정·재통보가 속보보다 앞선다
        for it in items:
            tp = str(it.get('fcTp') or '')
            if tp not in rank:
                continue   # 국외 지진은 뺀다
            tm = str(it.get('tmEqk') or '')[:12]
            lat, lon, mt = fnum(it.get('lat')), fnum(it.get('lon')), fnum(it.get('mt'))
            if len(tm) < 12 or lat is None or lon is None or mt is None:
                continue
            row = [tm, round(lat, 3), round(lon, 3), mt, (it.get('loc') or '').strip(), str(it.get('inT') or '').strip(), rank[tp]]
            if tm not in best or best[tm][6] <= row[6]:
                best[tm] = row
        rows = sorted((r[:6] for r in best.values()), key=lambda r: r[0], reverse=True)
        save('eqk.json', dict(updated=n.strftime('%Y-%m-%d %H:%M'), list=rows))
        print(f'지진: 최근 3일 국내 {len(rows)}건')
    except (KmaErr, Limit) as e:
        print('지진 정보 못 받음:', e)
    finally:
        stop_reason = keep


# ---------------- 고속도로 휴게소 날씨 (한국도로공사) ----------------
EX_KEY = os.environ.get('EX_KEY', '').strip()
EX_URL = 'https://data.ex.co.kr/openapi/restinfo/restWeatherList'


def mode_road():
    """휴게소별 날씨 (호출 1~3번). 앱에서 '고속도로 날씨'를 눌렀을 때만 내려받는다"""
    global calls
    if not EX_KEY:
        print('고속도로 날씨: EX_KEY가 없어서 건너뛰어요')
        return
    n = now_kst()
    rows, seen = [], set()
    for back in (0, 1, 2):   # 이번 시각 자료가 아직 없으면 한 시간씩 앞으로
        t = n - dt.timedelta(hours=back)
        page = 1
        while page <= 5:
            q = dict(key=EX_KEY, type='json', sdate=t.strftime('%Y%m%d'), stdHour=t.strftime('%H'), numOfRows=999, pageNo=page)
            url = EX_URL + '?' + urllib.parse.urlencode(q)
            calls += 1
            try:
                with urllib.request.urlopen(url, timeout=40) as r:
                    j = json.loads(r.read().decode('utf-8', 'replace'))
            except Exception as e:
                print('고속도로 날씨 못 받음:', e)
                return
            lst = j.get('list') or []
            if page == 1 and not lst:
                print(f"고속도로 날씨 {t:%H}시: 자료 없음 ({j.get('code')} {j.get('message')})")
                break
            for it in lst:
                a, b = fnum(it.get('yValue')), fnum(it.get('xValue'))
                if a is None or b is None:
                    continue
                lat, lon = (a, b) if a < b else (b, a)
                if not (32 < lat < 40 and 123 < lon < 133):
                    continue
                key = it.get('unitCode') or it.get('unitName')
                if key in seen:
                    continue
                seen.add(key)
                v = lambda x: (lambda y: None if y is None or y <= -90 else y)(fnum(it.get(x)))   # -99 = 값 없음
                wx = re.sub(r'\(.*?\)', '', (it.get('weatherContents') or '')).strip()
                rows.append([(it.get('unitName') or '').strip(), (it.get('routeName') or '').strip(),
                             'S' if it.get('updownTypeCode') == 'S' else 'E', round(lat, 4), round(lon, 4),
                             wx, v('tempValue'), v('sensoryTemp'), v('rainfallValue'), v('rainfallstrengthValue'), v('snowValue'),
                             v('humidityValue'), v('windValue'), ''])
            total = int(fnum(j.get('count')) or len(lst))
            if page * 999 >= total:
                break
            page += 1
        if rows:
            save('road.json', dict(time=t.strftime('%Y-%m-%d %H:00'), list=rows))
            print(f'고속도로 날씨({t:%H}시): 휴게소 {len(rows)}곳')
            return
    print('고속도로 날씨: 받은 곳이 없어 저장하지 않았어요')


# ---------------- 해·달 (한국천문연구원) ----------------
SUN_URL = 'https://apis.data.go.kr/B090041/openapi/service/RiseSetInfoService/getLCRiseSetInfo'


def _hm(v):
    v = str(v or '').strip().replace(':', '')
    return v[:2] + ':' + v[2:4] if len(v) >= 4 and v[:4].isdigit() else ''


def mode_sun():
    """지점마다 오늘·내일 해·달 뜨고 지는 시각 (하루 한 번, 지점당 2번)"""
    global stop_reason
    keep = stop_reason
    n = now_kst()
    days = [(n + dt.timedelta(days=i)).strftime('%Y%m%d') for i in (0, 1)]
    old = load('sun.json') or {}
    out = {k: v for k, v in (old.get('st') or {}).items()}

    def one(p):
        r = {}
        for d in days:
            items, _ = get(SUN_URL, dict(_type='json', dataType=None, locdate=d, longitude=f"{p['lon']:.4f}", latitude=f"{p['lat']:.4f}", dnYn='Y'))
            if items:
                it = items[0]
                r[d] = [_hm(it.get('sunrise')), _hm(it.get('sunset')), _hm(it.get('moonrise')), _hm(it.get('moonset'))]
        return r or None
    try:
        res = run_all(one, PTS)
        got = 0
        for k, v in res.items():
            if v:
                out[str(k)] = {d: x for d, x in v.items()}
                got += 1
        for k in list(out):   # 지난 날짜는 지운다
            out[k] = {d: x for d, x in out[k].items() if d >= days[0]}
        save('sun.json', dict(days=days, st=out))
        print(f'해·달: {got}/{len(PTS)}곳')
    except (KmaErr, Limit) as e:
        print('해·달 못 받음:', e)
    finally:
        stop_reason = keep


# ---------------- 생활기상지수·꽃가루 (시·도별) ----------------
SIDO_CODE = {'서울': '11', '부산': '26', '대구': '27', '인천': '28', '광주': '29', '대전': '30', '울산': '31', '세종': '36', '경기': '41',
             '강원': '51', '충북': '43', '충남': '44', '전북': '52', '전남': '46', '경북': '47', '경남': '48', '제주': '50'}
OLD_CODE = {'51': '42', '52': '45'}   # 강원·전북 옛 코드


def _idx_value(it, kind):
    """응답 한 줄에서 '오늘' 값을 고른다 (today 또는 h0·h3… 중)"""
    for k in ('today', 'h0', 'h3'):
        if k in it and fnum(it.get(k)) is not None:
            if kind in ('uv', 'senta'):
                hs = [fnum(it.get(f'h{i}')) for i in range(0, 13, 3)]
                hs = [x for x in hs if x is not None]
                if hs:
                    return max(hs)
            return fnum(it.get(k))
    return None


LIFE_OPS = [   # (이름, 서비스, 기능, 달)
    ('uv', 'LivingWthrIdxService', 'getUVIdx', range(1, 13)),
    ('air', 'LivingWthrIdxService', 'getAirDiffusionIdx', (11, 12, 1, 2, 3, 4, 5)),
    ('senta', 'LivingWthrIdxService', 'getSenTaIdx', (5, 6, 7, 8, 9)),
    ('pine', 'HealthWthrIdxService', 'getPinePollenRiskIdx', (4, 5)),
    ('oak', 'HealthWthrIdxService', 'getOakPollenRiskIdx', (4, 5)),
    ('weed', 'HealthWthrIdxService', 'getWeedsPollenRiskndx', (8, 9, 10)),
]


def mode_life():
    """생활기상지수·꽃가루: 시·도 17곳 코드로 받는다 (기능마다 17번)"""
    global stop_reason
    keep = stop_reason
    n = now_kst() - dt.timedelta(hours=1)
    tm = n.replace(hour=18 if n.hour >= 18 else 6, minute=0, second=0, microsecond=0)
    if n.hour < 6:
        tm = (n - dt.timedelta(days=1)).replace(hour=18, minute=0, second=0, microsecond=0)
    old = load('life.json') or {}
    out = dict(time=tm.strftime('%Y%m%d%H'), ops=old.get('ops') or {})
    areas = {pre: [pre + '00000000'] + ([OLD_CODE[pre] + '00000000'] if pre in OLD_CODE else []) for pre in SIDO_CODE.values()}
    areas['36'] = ['3611000000', '3600000000']
    try:
        for kind, svc, op, months in LIFE_OPS:
            if now_kst().month not in months:
                continue
            paths = [out['ops'][kind]] if out['ops'].get(kind) else [f'{svc}V{v}/{op}V{v}' for v in (5, 4, 3)]
            for path in paths:
                sido, bad = {}, None
                for pre, codes in areas.items():
                    for code in codes:
                        try:
                            items, _ = get(path, dict(pageNo=1, numOfRows=10, areaNo=code, time=tm.strftime('%Y%m%d%H')))
                        except KmaErr as e:
                            if not sido:
                                bad = e
                            items = []
                        if bad:
                            break
                        v = _idx_value(items[0], kind) if items else None
                        if items and v is None and not sido:
                            print(f'  {kind}: 응답 모양 확인 필요 → {json.dumps(items[0], ensure_ascii=False)[:300]}')
                        if v is not None:
                            sido[pre] = v
                            break
                    if bad:
                        break
                if bad:
                    print(f'  {kind} {path}: {bad}')
                    continue
                if sido:
                    out[kind] = sido
                    out['ops'][kind] = path
                    print(f'생활지수 {kind}: 시·도 {len(sido)}곳 ({path})')
                else:
                    print(f'생활지수 {kind}: 값 없음 ({path})')
                break
        save('life.json', out)
    except Limit as e:
        print('생활지수 못 받음:', e)
    finally:
        stop_reason = keep


# ---------------- 산악 날씨 (산림청) ----------------
MT_URL = os.environ.get('MT_URL', 'https://apis.data.go.kr/1400377/mtweather/mountListSearch')
MT_AREA = {'서울': '01', '세종': '02', '부산': '03', '대구': '04', '광주': '05', '인천': '06', '대전': '07', '울산': '08', '경기': '09',
           '강원': '10', '충남': '11', '충북': '12', '전남': '13', '전북': '14', '경남': '15', '경북': '16', '제주': '17'}


def mode_mt():
    """산악 관측소 날씨 (호출 2~8번). 관측시간(tm)을 10분 단위로 줘야 값이 온다"""
    global stop_reason
    keep = stop_reason
    try:
        n = now_kst()
        base = n.replace(minute=n.minute // 10 * 10, second=0, microsecond=0)
        for back in (20, 30, 60, 90):
            t = base - dt.timedelta(minutes=back)
            rows, page = [], 1
            while page <= 3:
                items, total = get(MT_URL, dict(_type='json', pageNo=page, numOfRows=600, tm=t.strftime('%Y%m%d%H%M')))
                for it in items:
                    rows.append([str(it.get('obsid') or ''), (it.get('obsname') or '').strip(), str(it.get('localarea') or it.get('localArea') or '').zfill(2),
                                 str(it.get('tm') or ''), fnum(it.get('tm2m')), fnum(it.get('hm2m')), fnum(it.get('ws2m')),
                                 (it.get('wd2mstr') or '').strip().replace('-', ''), fnum(it.get('cprn')) if fnum(it.get('cprn')) is not None else fnum(it.get('rn'))])
                if page * 600 >= total or not items:
                    break
                page += 1
            ok = sum(1 for r in rows if r[4] is not None)
            print(f'  산악 {t:%H:%M}: {len(rows)}곳 중 기온 있는 곳 {ok}')
            if ok >= 50:
                rows = [r for r in rows if r[4] is not None]
                save('mt.json', dict(updated=n.strftime('%Y-%m-%d %H:%M'), list=rows))
                print(f'산악 날씨: {len(rows)}곳')
                return
        print('산악 날씨: 값이 있는 관측 자료를 못 받았어요')
    except (KmaErr, Limit) as e:
        print('산악 날씨 못 받음:', e)
    finally:
        stop_reason = keep


# ---------------- 한파·무더위 쉼터 (재난안전데이터공유플랫폼) ----------------
SAFE_BASE = 'https://www.safetydata.go.kr/V2/api/'
SHELTERS = {   # 종류: (데이터 번호, 키 이름, 보여 줄 달)
    'heat': (os.environ.get('HEAT_ID', 'DSSP-IF-10942'), 'HEAT_KEY', (5, 6, 7, 8, 9)),
    'cold': (os.environ.get('COLD_ID', 'DSSP-IF-10804'), 'COLD_KEY', (11, 12, 1, 2, 3)),
}


def _pick(it, *names):
    low = {k.lower(): v for k, v in it.items()}
    for n in names:
        v = low.get(n.lower())
        if v not in (None, ''):
            return v
    return None


def _safe_rows(did, key):
    global calls
    rows, page = [], 1
    while page <= 80:
        url = SAFE_BASE + did + '?' + urllib.parse.urlencode(dict(serviceKey=key, returnType='json', pageNo=page, numOfRows=1000))
        calls += 1
        with urllib.request.urlopen(url, timeout=60) as r:
            j = json.loads(r.read().decode('utf-8', 'replace'))
        body = j.get('body') if isinstance(j.get('body'), list) else (j.get('data') or (j.get('response') or {}).get('body') or [])
        if isinstance(body, dict):
            body = body.get('items') or body.get('item') or []
        if page == 1:
            hd = j.get('header') or {}
            print(f"  응답: {hd.get('resultCode')} {hd.get('resultMsg')} 전체 {j.get('totalCount')}")
            if body:
                print('  예:', json.dumps(body[0], ensure_ascii=False)[:300])
        if not body:
            break
        rows += body
        try:
            total = int(float(str(j.get('totalCount') or 0)))
        except ValueError:
            total = 0
        if (total and page * 1000 >= total) or len(body) < 1000:
            break
        page += 1
    print(f'  {len(rows)}곳 받음 ({page}쪽)')
    return rows


def mode_shelter(force=False):
    """쉼터 목록을 받아 지점마다 가까운 3곳(5km 안)만 남긴다. 철이 아닐 때는 건너뛴다(직접 실행하면 받는다)"""
    old = load('shelters.json') or {}
    out = dict(old)
    for kind, (did, keyname, months) in SHELTERS.items():
        key = os.environ.get(keyname, '').strip()
        if not did or not key:
            print(f'쉼터 {kind}: 데이터 번호나 키가 없어서 건너뛰어요')
            continue
        if not force and now_kst().month not in months:
            continue
        try:
            rows = _safe_rows(did, key)
        except Exception as e:
            print(f'쉼터 {kind} 못 받음: {e}')
            continue
        sh = []
        for it in rows:
            lat = fnum(_pick(it, 'LA', 'LAT', 'la', 'latitude', 'YCORD', 'Y'))
            lon = fnum(_pick(it, 'LO', 'LOT', 'lo', 'longitude', 'XCORD', 'X'))
            if lat is None or lon is None:
                continue
            if lat > lon:
                lat, lon = lon, lat
            if not (32 < lat < 40 and 123 < lon < 133):
                continue
            name = str(_pick(it, 'REARE_NM', 'RSTR_FCLTY_NM', 'RSTR_NM', 'FCLTY_NM', 'NM', 'name') or '').strip()
            addr = str(_pick(it, 'RONA_DADDR', 'RN_DTL_ADRES', 'DADDR', 'DTL_ADRES', 'ADRES', 'ADDR') or '').strip()
            b = str(_pick(it, 'WKDY_OPER_BGNG_HR', 'WKDAY_OPER_BEGIN_TIME') or '')
            e = str(_pick(it, 'WKDY_OPER_END_HR', 'WKDAY_OPER_END_TIME') or '')
            hm = lambda t: (t.replace(':', '')[:2] + ':' + t.replace(':', '')[2:4]) if len(t.replace(':', '')) >= 4 else ''
            hours = f'평일 {hm(b)}~{hm(e)}' if hm(b) and hm(e) else ''
            sh.append((lat, lon, name, ' '.join(addr.split()[:4]), hours))
        if not sh:
            print(f'쉼터 {kind}: 좌표가 있는 곳이 없어요 (응답 모양 확인 필요)')
            continue
        near = {}
        for p in PTS:
            box = [x for x in sh if abs(x[0] - p['lat']) < 0.05 and abs(x[1] - p['lon']) < 0.06]   # 5km 안쪽만 먼저 추린다
            cand = sorted(((_km(p['lat'], p['lon'], a, b), n, ad, h) for a, b, n, ad, h in box), key=lambda x: x[0])[:3]
            cand = [[n, ad, round(km, 1), h] for km, n, ad, h in cand if km <= 5]
            if cand:
                near[str(p['id'])] = cand
        out[kind] = near
        out[kind + '_n'] = len(sh)
        print(f'쉼터 {kind}: 전국 {len(sh)}곳, 가까운 쉼터가 있는 지점 {len(near)}/{len(PTS)}')
    out['updated'] = now_kst().strftime('%Y-%m-%d %H:%M')
    save('shelters.json', out)


# ---------------- 기압 변화 (API허브 지상관측 시간자료) ----------------
HUB_KEY = os.environ.get('APIHUB_KEY', '').strip()
HUB_SFC = 'https://apihub.kma.go.kr/api/typ01/url/kma_sfctm2.php'


def _hub_ps(t):
    """t 시각 전국 관측소 해면기압 {관측소번호: hPa}"""
    global calls
    url = HUB_SFC + '?' + urllib.parse.urlencode(dict(tm=t.strftime('%Y%m%d%H00'), stn=0, help=0, authKey=HUB_KEY))
    text = ''
    for tries in range(3):   # API허브는 해외(GitHub)에서 느릴 때가 있어 넉넉히 기다리고 다시 시도한다
        calls += 1
        try:
            with urllib.request.urlopen(url, timeout=120) as r:
                text = r.read().decode('euc-kr', 'replace')
            break
        except Exception as e:
            if getattr(e, 'code', None) in (401, 403) or tries == 2:
                raise
            print(f'  기압 {t:%H}시: 다시 시도 ({type(e).__name__})')
            time.sleep(10)
    out = {}
    for ln in text.splitlines():
        if not ln or ln.startswith('#'):
            continue
        c = ln.split()
        if len(c) < 9 or not c[1].isdigit():
            continue
        try:
            ps = float(c[8])   # TM STN WD WS GST_WD GST_WS GST_TM PA PS …
        except ValueError:
            continue
        if 900 < ps < 1100:
            out[c[1]] = ps
    return out


def mode_press():
    """지금·12시간 전·24시간 전 해면기압 (호출 3번)"""
    if not HUB_KEY:
        print('기압: APIHUB_KEY가 없어서 건너뛰어요')
        return
    n = now_kst().replace(minute=0, second=0, microsecond=0)
    try:
        for back in (0, 1, 2):   # 정시 자료가 늦게 올라오면 한 시간씩 앞으로
            t = n - dt.timedelta(hours=back)
            now = _hub_ps(t)
            if len(now) >= 30:
                break
        if len(now) < 30:
            print(f'기압: 지금 자료가 모자라요 ({len(now)}곳)')
            return
        h12, h24 = _hub_ps(t - dt.timedelta(hours=12)), _hub_ps(t - dt.timedelta(hours=24))
        st = {}
        for k, v in now.items():
            st[k] = [round(v, 1), round(v - h12[k], 1) if k in h12 else None, round(v - h24[k], 1) if k in h24 else None]
        save('press.json', dict(time=t.strftime('%Y-%m-%d %H:00'), st=st))
        drops = sum(1 for x in st.values() if (x[1] is not None and x[1] <= -5) or (x[2] is not None and x[2] <= -8))
        print(f'기압({t:%H}시): 관측소 {len(st)}곳, 빠르게 내려간 곳 {drops}')
    except Exception as e:
        print('기압 못 받음:', type(e).__name__, str(e)[:120])


# ---------------- 동네별 작은 파일 (앱·위젯은 내 동네 파일 하나만 받는다) ----------------
def _km(a, b, c, d):
    x = (d - b) * math.cos(math.radians((a + c) / 2))
    return math.hypot(x, c - a) * 111


def _air_region(sido, lat, lon):
    if sido == '경기':
        return '경기북부' if lat >= 37.7 else '경기남부'
    if sido == '강원':
        return '강원영동' if lon >= 128.6 else '강원영서'
    return sido


def write_points():
    """data/p/<지점>.json: 지금 날씨 + 단기예보 + 중기예보 + 미세먼지를 한 지점만 (2~4KB)
    data/pts.json: 시·군 예보 지점 좌표 (관측소 좌표는 앱에 들어 있다)"""
    now, fc, mid, air = load('now.json') or {}, load('fcst.json') or {}, load('mid.json') or {}, load('air.json') or {}
    wr = (load('warn.json') or {}).get('list') or []
    eq = (load('eqk.json') or {}).get('list') or []
    sun = (load('sun.json') or {}).get('st') or {}
    life = load('life.json') or {}
    shel = load('shelters.json') or {}
    prs = (load('press.json') or {}).get('st') or {}
    mon = now_kst().month
    since = (now_kst() - dt.timedelta(hours=48)).strftime('%Y%m%d%H%M')
    eq = [r for r in eq if r[0] >= since]
    try:
        cities = json.loads(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'cities.json'), encoding='utf-8').read())
    except (OSError, ValueError):
        cities = []
    ns, fs, ms = now.get('st') or {}, fc.get('st') or {}, mid.get('st') or {}
    air_st = [r for r in (air.get('st') or []) if r[4] is not None or r[5] is not None]
    tmr = (now_kst() + dt.timedelta(days=1)).strftime('%Y%m%d')
    afc = (air.get('fc') or {}).get(tmr) or {}
    changed = 0
    for p in PTS:
        k = str(p['id'])
        sk = k if not isinstance(p['id'], str) else str(min(ST, key=lambda s: _km(p['lat'], p['lon'], s['lat'], s['lon']))['id'])
        obj = dict(k=k, n=ns.get(k) or ns.get(sk), nu=now.get('updated'),
                   f=fs.get(k) or fs.get(sk), fd=fc.get('date'), fb=fc.get('base'),
                   m=(ms.get(sk) or {}).get('days'), mu=mid.get('tmFc'))
        if sun.get(k):
            obj['s'] = sun[k]
        sk2 = k if not isinstance(p['id'], str) else sk
        if prs.get(sk2):
            obj['pr'] = prs[sk2]   # [해면기압, 12시간 변화, 24시간 변화]
        for kind, (_, _, months) in SHELTERS.items():   # 철에 맞는 쉼터만 넣는다
            if mon in months and (shel.get(kind) or {}).get(k):
                obj.setdefault('sh', {})[kind] = shel[kind][k]
        if air_st:
            best = min(air_st, key=lambda r: _km(p['lat'], p['lon'], r[2], r[3]))
            obj['sd'] = best[1]   # 시·도 (산악 날씨 고르기용)
            pre = SIDO_CODE.get(best[1])
            if pre:
                li = {}
                for kind in ('uv', 'air', 'senta', 'frz', 'pine', 'oak', 'weed'):
                    d = life.get(kind) or {}
                    v = d.get(pre, d.get(OLD_CODE.get(pre, ''), None))
                    if v is not None:
                        li[kind] = v
                if li:
                    obj['li'] = li
            km = _km(p['lat'], p['lon'], best[2], best[3])
            if km <= 30:
                reg = _air_region(best[1], best[2], best[3])
                obj['a'] = dict(name=best[0], km=round(km, 1), p10=best[4], p25=best[5], time=air.get('time'),
                                t10=(afc.get('PM10') or {}).get(reg), t25=(afc.get('PM25') or {}).get(reg))
        if wr:
            names = [p['name']]
            near = [c for c in cities if _km(p['lat'], p['lon'], c[2], c[3]) <= 15]
            if near:
                names.append(min(near, key=lambda c: _km(p['lat'], p['lon'], c[2], c[3]))[1])
            w = warns_for(names, wr)
            if w:
                obj['w'] = w
        # 최근 48시간 안, 느낄 만한 지진만: 규모 2.5↑ 80km 안, 3.5↑ 200km 안, 4.5↑ 400km 안
        for tm, qlat, qlon, mt, loc, it in eq:
            km = _km(p['lat'], p['lon'], qlat, qlon)
            reach = 400 if mt >= 4.5 else 200 if mt >= 3.5 else 80 if mt >= 2.5 else 0
            if km <= reach:
                obj['q'] = dict(t=tm, mt=mt, loc=loc, km=round(km), it=it)
                break
        path = os.path.join(ROOT, 'p', k + '.json')
        text = json.dumps(obj, ensure_ascii=False, separators=(',', ':'))
        try:
            if open(path, encoding='utf-8').read() == text:
                continue
        except OSError:
            pass
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w', encoding='utf-8') as f:
            f.write(text)
        changed += 1
    save('pts.json', PTS_POS)
    print(f'동네별 파일: {changed}/{len(PTS)}개 바뀜')



def main():
    if not KEY:
        sys.exit('KMA_KEY(인증키)가 없어요. GitHub 저장소 Settings → Secrets → Actions에 KMA_KEY를 넣어 주세요.')
    modes = sys.argv[1:] or ['now']
    if 'all' in modes:
        modes = ['now', 'fcst', 'backfill', 'daily', 'mid']
    fns = dict(now=mode_now, fcst=mode_fcst, backfill=mode_backfill, daily=mode_daily, mid=mode_mid, air=mode_air, fest=mode_fest, warn=mode_warn, eqk=mode_eqk, road=mode_road, sun=mode_sun, life=mode_life, mt=mode_mt, press=mode_press, split=mode_split,
               shelter=lambda: mode_shelter(force=sys.argv[1:] == ['shelter']))
    for m in modes:
        if stop_reason:
            break
        fns[m]()
    if any(m in modes for m in ('now', 'fcst', 'mid', 'air', 'warn', 'eqk', 'sun', 'life', 'shelter', 'press')):
        write_points()
    print(f'공공데이터 호출 {calls}번')
    if stop_reason:
        print('멈춘 이유:', stop_reason)
        if '인증키' in stop_reason:
            sys.exit(1)


if __name__ == '__main__':
    main()
