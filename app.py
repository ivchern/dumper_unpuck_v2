from flask import Flask, render_template, request, jsonify
import sqlite3
import os
from parser_service import AutoArchiveProcessor
import re
import json
from typing import Any
from datetime import datetime

def robust_parse_date(date_str):
    if not date_str: return None
    date_str = date_str.lower().strip()
    
    # 1. Standard VK JSON format from our parser
    try:
        return datetime.strptime(date_str, '%d.%m.%Y %H:%M')
    except Exception: pass
    
    # 2. ISO format fallback
    try:
        return datetime.fromisoformat(date_str.replace(' ', 'T').replace('z', '+00:00'))
    except Exception: pass
    
    # 3. HTML text dates like: "24 мар 2018 в 12:30" or "вчера в 12:30"
    months = {"янв": 1, "фев": 2, "мар": 3, "апр": 4, "мая": 5, "июн": 6, "июл": 7, "авг": 8, "сен": 9, "окт": 10, "ноя": 11, "дек": 12}
    now = datetime.now()
    
    m = re.search(r'(\d{1,2})\s+([а-я]+)\s+(\d{4})', date_str)
    if m:
        try:
            day, mon_str, year = int(m.group(1)), m.group(2)[:3], int(m.group(3))
            tm = re.search(r'(\d{1,2}):(\d{2})', date_str)
            hr, mn = (int(tm.group(1)), int(tm.group(2))) if tm else (0,0)
            return datetime(year, months.get(mon_str, 1), day, hr, mn)
        except Exception: pass
        
    m = re.search(r'(\d{1,2})\s+([а-я]+)\s*(?:в\s+)?(\d{1,2}):(\d{2})', date_str)
    if m:
        try:
            day, mon_str, hr, mn = int(m.group(1)), m.group(2)[:3], int(m.group(3)), int(m.group(4))
            return datetime(now.year, months.get(mon_str, 1), day, hr, mn)
        except Exception: pass
        
    tm = re.search(r'(\d{1,2}):(\d{2})', date_str)
    if tm:
        try:
            return datetime(now.year, now.month, now.day, int(tm.group(1)), int(tm.group(2)))
        except Exception: pass
        
    return None

app = Flask(__name__)
DATABASE = 'messages.db'
UPLOAD_FOLDER = 'uploads'
ALLOWED_EXTENSIONS = {'rar', 'zip'}
# ponytail: nsfwjs worker inside the app, not a separate Parse server
NSFW_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'nsfw')
STATUS_LOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'status.log')


def status_log(text):
    try:
        with open(STATUS_LOG, 'a', encoding='utf-8') as f:
            f.write(f'{datetime.now():%Y-%m-%d %H:%M:%S} {text}\n')
    except Exception:
        pass


@app.route('/api/status_log', methods=['POST'])
def status_log_api():
    status_log(str((request.json or {}).get('text') or '')[:500])
    return jsonify({'ok': True})


class MessageDatabase:
    def __init__(self, db_name):
        self.db_name = db_name

    def create_favorites_table(self):
        with sqlite3.connect(self.db_name) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS favorites (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    message_id INTEGER NOT NULL,
                    table_name TEXT NOT NULL,
                    chat_id TEXT,
                    author_name TEXT,
                    message_text TEXT,
                    message_date TEXT,
                    attachment_links TEXT,
                    UNIQUE(message_id, table_name)
                )
            ''')
            conn.commit()

    def create_table(self, table_name):
        with sqlite3.connect(self.db_name) as conn:
            cursor = conn.cursor()
            cursor.execute(f'''
                CREATE TABLE IF NOT EXISTS {table_name} (
                    id INTEGER NOT NULL,  
                    chat_id TEXT,
                    file_chat TEXT,
                    author_name TEXT,
                    author_link TEXT,
                    message_text TEXT,
                    message_date TEXT,
                    attachment_links TEXT
                )
            ''')
            # FTS5 Indexing corresponding to the table (Contentless standalone table for custom lemmatization inserts)
            cursor.execute(f'''
                CREATE VIRTUAL TABLE IF NOT EXISTS {table_name}_fts USING fts5(
                    message_text_raw,
                    message_text_lemma
                )
            ''')

    def insert_data(self, json_data, table_name):
        with sqlite3.connect(self.db_name) as conn:
            cursor = conn.cursor()
            cursor.executemany(f'''
                INSERT INTO {table_name} (
                    id, chat_id, file_chat, author_name, author_link, message_text, message_date, attachment_links
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ''', [
                (
                    item['id'],
                    item['chat_id'],
                    item['file_chat'],
                    item['author_name'],
                    item['author_link'],
                    item['message_text'],
                    item['message_date'],
                    json.dumps(item.get('attachment_links', []))
                ) for item in json_data
            ])
            cursor.executemany(f'''
                INSERT OR REPLACE INTO {table_name}_fts (rowid, message_text_raw, message_text_lemma)
                VALUES (?, ?, ?)
            ''', [
                (
                    item['id'],
                    item.get('message_text', ''),
                    item.get('message_lemmatized', '')
                ) for item in json_data
            ])

    def commit_and_close(self):
        pass  # You can keep this method empty since closing the connection after each operation

    def execute_query(self, query):
        with sqlite3.connect(self.db_name) as conn:
            cursor = conn.cursor()
            cursor.execute(query)
            results = cursor.fetchall()
        return results

db = MessageDatabase(DATABASE)
db.create_favorites_table()


def create_nsfw_table():
    with sqlite3.connect(DATABASE) as conn:
        conn.execute('''
            CREATE TABLE IF NOT EXISTS nsfw_results (
                image_url TEXT PRIMARY KEY,
                table_name TEXT,
                message_id INTEGER,
                top_class TEXT,
                sexy REAL,
                porn REAL,
                flagged INTEGER,
                raw_json TEXT,
                checked_at TEXT
            )
        ''')


create_nsfw_table()


def create_sense_table():
    with sqlite3.connect(DATABASE) as conn:
        conn.execute('''
            CREATE TABLE IF NOT EXISTS sense_results (
                table_name TEXT,
                message_id INTEGER,
                prob REAL,
                flagged INTEGER,
                checked_at TEXT,
                PRIMARY KEY (table_name, message_id)
            )
        ''')


create_sense_table()


def nsfw_scores(preds):
    if not isinstance(preds, list) or not preds:
        raise ValueError('bad predictions')
    scores = {str(p.get('className', '')).lower(): float(p.get('probability') or 0) for p in preds}
    top = max(scores, key=scores.get)
    return top, scores.get('sexy', 0.0), scores.get('porn', 0.0), int(top in ('sexy', 'porn'))


_nsfw_proc = None
_nsfw_lock = __import__('threading').Lock()
_nsfw_wait = {}
_nsfw_ids = __import__('itertools').count(1)
_nsfw_reader = None
_nsfw_reader_proc = None
_nsfw_err = ''


def _nsfw_stop():
    global _nsfw_proc
    proc = _nsfw_proc
    _nsfw_proc = None
    if proc and proc.poll() is None:
        proc.kill()


def _ensure_nsfw_deps():
    # ponytail: npm ci on first scan, don't vendor 359MB node_modules
    if os.path.isdir(os.path.join(NSFW_DIR, 'node_modules', 'nsfwjs')):
        return
    import subprocess
    print('nsfw: ставлю зависимости (npm ci), первый раз...')
    cmd = ['npm.cmd', 'ci'] if os.name == 'nt' else ['npm', 'ci']
    try:
        subprocess.run(cmd, cwd=NSFW_DIR, check=True, timeout=600)
    except Exception as e:
        raise RuntimeError(f'npm ci в nsfw/ не прошёл: {e}') from e


def _nsfw_worker():
    global _nsfw_proc
    import subprocess
    # ponytail: one stdout reader. two scans used to steal the ready line and kill the process
    with _nsfw_lock:
        return _nsfw_worker_locked()


def _nsfw_worker_locked():
    global _nsfw_proc
    import subprocess
    import threading
    if _nsfw_proc and _nsfw_proc.poll() is None:
        _ensure_nsfw_reader(_nsfw_proc)
        return _nsfw_proc
    _ensure_nsfw_deps()
    _nsfw_proc = subprocess.Popen(
        ['node', 'worker.mjs'],
        cwd=NSFW_DIR,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding='utf-8',
        bufsize=1,
    )
    threading.Thread(target=_nsfw_stderr_loop, args=(_nsfw_proc,), daemon=True).start()
    ready = _nsfw_proc.stdout.readline()
    if not ready:
        _nsfw_stop()
        raise RuntimeError(_nsfw_err or 'nsfw worker не стартовал')
    msg = json.loads(ready)
    if not msg.get('ready'):
        _nsfw_stop()
        raise RuntimeError(msg.get('error') or _nsfw_err or 'nsfw worker не стартовал')
    status_log(f"nsfw wasm simd={msg.get('simd')} threads={msg.get('threads')}")
    _ensure_nsfw_reader(_nsfw_proc)
    return _nsfw_proc


def _nsfw_stderr_loop(proc):
    global _nsfw_err
    try:
        for line in iter(proc.stderr.readline, ''):
            text = line.strip()
            if text:
                _nsfw_err = (_nsfw_err + ' | ' + text)[-500:]
    except Exception:
        pass


def _nsfw_reader_loop(proc):
    try:
        for line in iter(proc.stdout.readline, ''):
            try:
                data = json.loads(line)
            except Exception:
                continue
            ev = _nsfw_wait.get(data.get('id'))
            if not ev:
                continue
            ev['data'] = data
            ev['event'].set()
    finally:
        if _nsfw_reader_proc is not proc:
            return
        err = _nsfw_err or 'nsfw worker умер'
        for ev in list(_nsfw_wait.values()):
            if not ev['event'].is_set():
                ev['data'] = {'error': err}
                ev['event'].set()


def _ensure_nsfw_reader(proc):
    global _nsfw_reader, _nsfw_reader_proc
    import threading
    if _nsfw_reader_proc is proc and _nsfw_reader and _nsfw_reader.is_alive():
        return
    _nsfw_reader = threading.Thread(target=_nsfw_reader_loop, args=(proc,), daemon=True)
    _nsfw_reader_proc = proc
    _nsfw_reader.start()


def classify_many(urls):
    if not urls:
        return []
    import threading
    proc = _nsfw_worker()
    events = []
    with _nsfw_lock:
        try:
            for url in urls:
                ev = {'event': threading.Event(), 'data': None, 'url': url, 'id': next(_nsfw_ids)}
                _nsfw_wait[ev['id']] = ev
                events.append(ev)
            proc.stdin.write(''.join(json.dumps({'id': ev['id'], 'url': ev['url']}) + '\n' for ev in events))
            proc.stdin.flush()
        except Exception:
            _nsfw_stop()
            raise
    out = []
    for ev in events:
        if not ev['event'].wait(120):
            out.append({'url': ev['url'], 'error': 'timeout'})
        else:
            data = ev['data'] or {}
            if data.get('error'):
                out.append({'url': ev['url'], 'error': data['error']})
            else:
                top, sexy, porn, flagged = nsfw_scores(data['preds'])
                out.append({'url': ev['url'], 'top': top, 'sexy': sexy, 'porn': porn, 'flagged': flagged, 'raw': data['preds']})
        _nsfw_wait.pop(ev['id'], None)
    return out


import atexit
atexit.register(_nsfw_stop)


def _nsfw_selfcheck():
    top, sexy, porn, flagged = nsfw_scores([
        {'className': 'Sexy', 'probability': 0.9},
        {'className': 'Porn', 'probability': 0.05},
        {'className': 'Neutral', 'probability': 0.05},
    ])
    assert (top, flagged) == ('sexy', 1) and sexy > porn
    assert nsfw_scores([{'className': 'Neutral', 'probability': 1}])[3] == 0


import urllib.request

_SUN_URL = re.compile(r'^https://sun(\d+)(-\d+\.userapi\.com/.+)$', re.I)
_NOT_IMAGE = re.compile(r'\.(mp4|webm)(?:$|\?)', re.I)


def sun1_fallback(url):
    m = _SUN_URL.match(url or '')
    if not m or m.group(1) == '1':
        return None
    return f'https://sun1{m.group(2)}'


class _KeepHead(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None and req.get_method() == 'HEAD':
            new.method = 'HEAD'
        return new


def _probe_image(url):
    import urllib.request
    if _NOT_IMAGE.search(url or ''):
        return None
    opener = urllib.request.build_opener(_KeepHead)
    final = url
    ctype = ''
    try:
        req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'}, method='HEAD')
        with opener.open(req, timeout=2) as resp:
            ctype = (resp.headers.get('Content-Type') or '').lower()
            final = resp.geturl()
            if 'image/' in ctype:
                return final
            if ctype:
                return None
    except Exception:
        return None
    try:
        req = urllib.request.Request(final, headers={'User-Agent': 'Mozilla/5.0'})
        with urllib.request.urlopen(req, timeout=2) as resp:
            head = resp.read(16)
            if resp.status == 200 and (head[:3] == b'\xff\xd8\xff' or head.startswith(b'\x89PNG')):
                return resp.geturl()
    except Exception:
        return None
    return None


def resolve_vk_link(url):
    if not url:
        return None
    got = _probe_image(url)
    if got:
        return got
    alt = sun1_fallback(url)
    return _probe_image(alt) if alt else None


def _fix_selfcheck():
    import urllib.request
    assert sun1_fallback('https://sun2-74.userapi.com/c855016/v855016662/eca32/a.jpg') == 'https://sun1-74.userapi.com/c855016/v855016662/eca32/a.jpg'
    assert sun1_fallback('https://sun1-74.userapi.com/a.jpg') is None
    assert _probe_image('https://vkuservideo.net/a.mp4?extra=1') is None
    req = urllib.request.Request('http://a', method='HEAD')
    new = _KeepHead().redirect_request(req, None, 302, 'Found', {}, 'http://b')
    assert new.get_method() == 'HEAD'


@app.route('/api/fix_links', methods=['POST'])
def fix_links():
    hits = (request.json or {}).get('items') or []
    if len(hits) > 20:
        return jsonify({'error': 'batch too big'}), 400
    allowed = set(get_table_list())
    jobs = []
    with sqlite3.connect(DATABASE) as conn:
        cur = conn.cursor()
        for hit in hits:
            table = str(hit.get('table') or '')
            if table not in allowed or not re.fullmatch(r'[A-Za-z0-9_]+', table):
                continue
            try:
                mid = int(hit.get('id'))
            except (TypeError, ValueError):
                continue
            row = cur.execute(f'SELECT attachment_links FROM {table} WHERE id=?', (mid,)).fetchone()
            if not row:
                continue
            try:
                links = json.loads(row[0] or '[]')
            except Exception:
                links = None
            urls = [u for u in (hit.get('urls') or []) if isinstance(u, str)]
            if urls:
                jobs.append({'table': table, 'id': mid, 'links': links, 'urls': urls})
    from concurrent.futures import ThreadPoolExecutor
    flat = [(job, url) for job in jobs for url in job['urls']]
    uniq = list(dict.fromkeys(url for _, url in flat))
    with ThreadPoolExecutor(max_workers=32) as pool:
        found = dict(zip(uniq, pool.map(resolve_vk_link, uniq)))
    fixed_urls = [found[url] for _, url in flat]
    out = []
    with sqlite3.connect(DATABASE) as conn:
        cur = conn.cursor()
        changed = {}
        for (job, url), fixed in zip(flat, fixed_urls):
            key = (job['table'], job['id'])
            if not fixed or fixed == url:
                out.append({'url': url, 'error': 'не починилось' if not fixed else None, 'same': fixed == url})
                continue
            links = changed.get(key, job['links'])
            if isinstance(links, list):
                links = [fixed if item == url else item for item in links]
                changed[key] = links
                job['links'] = links
            out.append({'url': url, 'fixed': fixed})
        for (table, mid), links in changed.items():
            cur.execute(f'UPDATE {table} SET attachment_links=? WHERE id=?', (json.dumps(links, ensure_ascii=False), mid))
        conn.commit()
    fixed_n = sum(1 for r in out if r.get('fixed'))
    err_n = sum(1 for r in out if r.get('error'))
    status_log(f'Ссылки: починено {fixed_n}, ошибок {err_n}, всего {len(out)}')
    for r in out:
        if r.get('error'):
            status_log(f'fix error {r.get("url", "")} {r.get("error")}')
    return jsonify({'results': out})


@app.route('/api/nsfw_scan', methods=['POST'])
def nsfw_scan():
    hits = (request.json or {}).get('items') or []
    if len(hits) > 20:
        return jsonify({'error': 'batch too big'}), 400
    out = []
    pending = []
    now = datetime.now().isoformat(timespec='seconds')
    with sqlite3.connect(DATABASE) as conn:
        for hit in hits:
            try:
                mid = int(hit.get('id'))
            except (TypeError, ValueError):
                continue
            table = str(hit.get('table') or '')[:200]
            for url in hit.get('urls') or []:
                if not isinstance(url, str) or not url.startswith(('http://', 'https://')):
                    out.append({'url': url, 'error': 'not a url'})
                    continue
                cached = conn.execute(
                    'SELECT top_class, sexy, porn, flagged FROM nsfw_results WHERE image_url=?',
                    (url,),
                ).fetchone()
                if cached:
                    out.append({'url': url, 'top': cached[0], 'sexy': cached[1], 'porn': cached[2], 'flagged': cached[3], 'cached': True})
                    continue
                pending.append((table, mid, url))
        try:
            fresh = classify_many([url for _, _, url in pending])
        except Exception as e:
            out.extend({'url': url, 'error': str(e)} for _, _, url in pending)
            status_log(f'NSFW сбой: {e}')
            return jsonify({'results': out})
        for (table, mid, url), item in zip(pending, fresh):
            if item.get('error'):
                out.append({'url': url, 'error': item['error']})
                continue
            conn.execute(
                '''INSERT OR REPLACE INTO nsfw_results
                   (image_url, table_name, message_id, top_class, sexy, porn, flagged, raw_json, checked_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)''',
                (url, table, mid, item['top'], item['sexy'], item['porn'], item['flagged'], json.dumps(item['raw'], ensure_ascii=False), now),
            )
            out.append({'url': url, 'top': item['top'], 'sexy': item['sexy'], 'porn': item['porn'], 'flagged': item['flagged'], 'cached': False})
        conn.commit()
    flagged_n = sum(1 for r in out if r.get('flagged'))
    err_n = sum(1 for r in out if r.get('error'))
    status_log(f'NSFW: Sexy/Porn {flagged_n}, ошибок {err_n}, всего {len(out)}')
    for r in out:
        if r.get('error'):
            status_log(f'nsfw error {r.get("url", "")} {r.get("error")}')
    return jsonify({'results': out})


@app.route('/api/sense_scan', methods=['POST'])
def sense_scan():
    items = (request.json or {}).get('items') or []
    if len(items) > 50:
        return jsonify({'error': 'batch too big'}), 400
    from sense_service import sense_score
    allowed = set(get_table_list())
    out = []
    pending = []
    now = datetime.now().isoformat(timespec='seconds')
    with sqlite3.connect(DATABASE) as conn:
        for item in items:
            try:
                mid = int(item.get('id'))
            except (TypeError, ValueError):
                continue
            table = str(item.get('table') or '')[:200]
            if table not in allowed:
                continue
            cached = conn.execute(
                'SELECT prob, flagged FROM sense_results WHERE table_name=? AND message_id=?',
                (table, mid),
            ).fetchone()
            if cached:
                out.append({'table': table, 'id': mid, 'prob': cached[0], 'flagged': cached[1], 'cached': True})
            else:
                pending.append((table, mid, str(item.get('text') or '')[:2000]))
        try:
            scored = sense_score([t for _, _, t in pending])
        except Exception as e:
            status_log(f'Смысл сбой: {e}')
            out.extend({'table': t, 'id': i, 'error': str(e)} for t, i, _ in pending)
            return jsonify({'results': out})
        for (table, mid, _), (prob, flagged) in zip(pending, scored):
            conn.execute(
                'INSERT OR REPLACE INTO sense_results (table_name, message_id, prob, flagged, checked_at) VALUES (?, ?, ?, ?, ?)',
                (table, mid, prob, flagged, now),
            )
            out.append({'table': table, 'id': mid, 'prob': prob, 'flagged': flagged, 'cached': False})
        conn.commit()
    flagged_n = sum(1 for r in out if r.get('flagged'))
    err_n = sum(1 for r in out if r.get('error'))
    status_log(f'Смысл: помечено {flagged_n}, ошибок {err_n}, всего {len(out)}')
    return jsonify({'results': out})


def load_flagged_messages(label, limit=500):
    with sqlite3.connect(DATABASE) as conn:
        rows = conn.execute(
            'SELECT table_name, message_id, top_class, sexy, porn FROM nsfw_results WHERE top_class=? ORDER BY checked_at DESC',
            (label,),
        ).fetchall()
    labels, order = {}, []
    for table, mid, top, sexy, porn in rows:
        key = (table, mid)
        if key not in labels:
            labels[key] = []
            order.append(key)
        score = sexy if label == 'sexy' else porn
        labels[key].append(f'{top} {score or 0:.2f}')
    allowed = set(get_table_list())
    results = []
    with sqlite3.connect(DATABASE) as conn:
        cur = conn.cursor()
        for table, mid in order[:limit]:
            if table not in allowed or not re.fullmatch(r'[A-Za-z0-9_]+', table or ''):
                continue
            cur.execute(f'SELECT * FROM {table} WHERE id=?', (mid,))
            row = cur.fetchone()
            if row:
                results.append({'table': table, 'row': row, 'nsfw_label': ', '.join(labels[(table, mid)])})
    return results


@app.route('/nsfw_checkpoint/<label>')
def nsfw_checkpoint(label):
    if label not in ('sexy', 'porn'):
        return 'no', 404
    return render_template(
        'search_page_fts.html',
        search_results=load_flagged_messages(label),
        tables=get_table_list(),
        use_pagination=True,
        context_count=5,
        nsfw_mode=label,
        selected_table='all',
    )
app.config['UPLOAD_FOLDER'] = UPLOAD_FOLDER
os.makedirs(UPLOAD_FOLDER, exist_ok=True)

# Глобальный замок: предотвращает параллельные загрузки
import threading
_upload_lock = threading.Lock()


def allowed_file(filename):
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS


def normalize_database_name(name: str) -> str:
    translit_dict = {
        'а': 'a', 'б': 'b', 'в': 'v', 'г': 'g', 'д': 'd', 'е': 'e', 'ё': 'e',
        'ж': 'zh', 'з': 'z', 'и': 'i', 'й': 'y', 'к': 'k', 'л': 'l', 'м': 'm',
        'н': 'n', 'о': 'o', 'п': 'p', 'р': 'r', 'с': 's', 'т': 't', 'у': 'u',
        'ф': 'f', 'х': 'h', 'ц': 'ts', 'ч': 'ch', 'ш': 'sh', 'щ': 'sch',
        'ъ': '', 'ы': 'y', 'ь': '', 'э': 'e', 'ю': 'yu', 'я': 'ya'
    }
    
    # Транслитерируем кириллицу в латиницу (заодно переведя в нижний регистр)
    name = name.lower()
    transliterated = ''.join(translit_dict.get(c, c) for c in name)
    
    # Заменяем все недопустимые символы на '_'
    normalized = re.sub(r'[^0-9a-z$_]', '_', transliterated)
    
    # Убираем лишние подряд идущие подчеркивания и по краям
    normalized = re.sub(r'_+', '_', normalized).strip('_')
    
    if not normalized:
        normalized = 'default_table'
        
    # Имя таблицы не может начинаться с цифры в SQLite
    if normalized[0].isdigit():
        normalized = 'table_' + normalized
        
    return normalized


def process_uploaded_archive(file) -> dict[str, Any]:
    base_table_name = normalize_database_name(os.path.splitext(file.filename)[0].lower())
    ext = file.filename.rsplit('.', 1)[1].lower()
    filename = f"{base_table_name}.{ext}"
    file_path = os.path.join(app.config['UPLOAD_FOLDER'], filename)
    file.save(file_path)

    processor = AutoArchiveProcessor()
    try:
        processed = processor.process_archive_auto(file_path, app.config['UPLOAD_FOLDER'])

        detected_format = processed['detected_format']
        table_name = f"{base_table_name}_json" if detected_format == 'json' else base_table_name
        if table_name in get_table_list():
            raise Exception(f'Таблица «{table_name}» уже загружена. Удалите её на главной странице, если нужно залить архив заново.')
        json_data = processed.get('data', [])

        db.create_table(table_name)
        db.insert_data(json_data, table_name)
        setup_fts_for_existing_tables()
    finally:
        # ponytail: архив в таблицу уже влит, хранить его дальше незачем
        if os.path.exists(file_path):
            os.remove(file_path)

    return {
        'table_name': table_name,
        'detected_format': detected_format,
        'rows_loaded': len(json_data),
        'source_files_count': processed.get('source_files_count', 0),
        'parsed_files_count': processed.get('parsed_files_count', 0),
    }


def get_upload_file_from_request():
    if 'file' not in request.files:
        return None, 'No file part'

    file = request.files['file']
    if file.filename == '':
        return None, 'No selected file'

    if not allowed_file(file.filename):
        return None, 'Invalid file extension'

    return file, None


def build_upload_status_message(processed_result: dict[str, Any]) -> str:
    detected_format = processed_result['detected_format'].upper()
    rows_loaded = processed_result['rows_loaded']
    source_files = processed_result['source_files_count']
    parsed_files = processed_result['parsed_files_count']
    table_name = processed_result['table_name']
    return (
        f"Archive uploaded successfully. Detected format: {detected_format}. "
        f"Processed files: {parsed_files}/{source_files}. "
        f"Rows loaded: {rows_loaded}. Table: {table_name}"
    )


def handle_upload_for_html_page():
    table_list = get_table_list()
    file, error = get_upload_file_from_request()
    if error:
        return render_template('index.html', table_list=table_list, upload_status=error)

    if not _upload_lock.acquire(blocking=False):
        return render_template('index.html', table_list=table_list,
                               error_status='⚠️ Уже выполняется другая загрузка. Пожалуйста, подождите её завершения.')
    try:
        processed_result = process_uploaded_archive(file)
    except Exception as e:
        return render_template('index.html', table_list=table_list, error_status=f'Ошибка: {e}')
    finally:
        _upload_lock.release()

    upload_status = build_upload_status_message(processed_result)
    return render_template('index.html', table_list=get_table_list(), upload_status=upload_status)


@app.route('/api/check_table', methods=['GET'])
def check_table_name():
    # ponytail: json-архивы получают суффикс _json, а формат до распаковки неизвестен — проверяем оба варианта
    base = normalize_database_name(os.path.splitext(request.args.get('filename', ''))[0].lower())
    existing = set(get_table_list())
    hit = next((t for t in (base, f'{base}_json') if t in existing), '')
    return jsonify({'exists': bool(hit), 'table': hit})


@app.route('/upload', methods=['POST'])
def upload():
    file, error = get_upload_file_from_request()
    if error:
        return jsonify({'error': error})

    if not _upload_lock.acquire(blocking=False):
        return jsonify({'error': 'Уже выполняется другая загрузка. Пожалуйста, подождите её завершения.'})

    try:
        processed_result = process_uploaded_archive(file)
    except Exception as e:
        return jsonify({'error': str(e)})
    finally:
        _upload_lock.release()

    return jsonify({
        'success': build_upload_status_message(processed_result),
        'detected_format': processed_result['detected_format'],
        'table_name': processed_result['table_name'],
        'rows_loaded': processed_result['rows_loaded'],
        'source_files_count': processed_result['source_files_count'],
        'parsed_files_count': processed_result['parsed_files_count'],
    })


@app.route('/', methods=['GET', 'POST'])
def index():
    table_list = get_table_list()
    if request.method == 'POST':
        return handle_upload_for_html_page()
    return render_template('index.html', table_list=table_list, upload_status=None, error_status=None)

@app.route('/upload_json', methods=['POST'])
def upload_json():
    return handle_upload_for_html_page()


@app.route('/query', methods=['POST'])
def query():
    user_query = request.form['query']
    results = db.execute_query(user_query)
    table_name = extract_table_name(user_query)
    return render_template('result.html', results=results, my_table=table_name)


@app.route('/replace_sun9', methods=['POST'])
def replace_sun9():
    updated = 0
    print('sun9 → sun1: старт')
    with sqlite3.connect(DATABASE) as conn:
        cur = conn.cursor()
        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        for table in tables:
            if table.startswith('sqlite_') or not re.fullmatch(r'[A-Za-z0-9_]+', table):
                continue
            cols = {r[1] for r in cur.execute(f'PRAGMA table_info({table})')}
            table_n = 0
            for col in ('attachment_links', 'image_url'):
                if col not in cols:
                    continue
                if col == 'image_url':
                    rows = [r[0] for r in cur.execute(f"SELECT {col} FROM {table} WHERE {col} LIKE '%://sun9-%'")]
                    existing = {r[0] for r in cur.execute(f'SELECT {col} FROM {table}')}
                    for old in rows:
                        new = old.replace('://sun9-', '://sun1-')
                        if new in existing:
                            cur.execute(f'DELETE FROM {table} WHERE {col}=?', (old,))
                        else:
                            cur.execute(f'UPDATE {table} SET {col}=? WHERE {col}=?', (new, old))
                            existing.discard(old)
                            existing.add(new)
                        table_n += 1
                    continue
                cur.execute(
                    f"UPDATE {table} SET {col} = REPLACE({col}, '://sun9-', '://sun1-') WHERE {col} LIKE '%://sun9-%'"
                )
                table_n += cur.rowcount
            if table_n:
                print(f'sun9 → sun1: {table} ({table_n})')
                updated += table_n
        conn.commit()
    if not updated:
        print('sun9 → sun1: совпадений нет')
    return jsonify({'success': f'Заменено строк: {updated}'})


@app.route('/manual_index', methods=['POST'])
def manual_index():
    try:
        setup_fts_for_existing_tables()
        return jsonify({'success': 'Ручная индексация успешно завершена! Все таблицы добавлены в умный поиск.'})
    except Exception as e:
        return jsonify({'error': f'Ошибка индексации: {e}'})


@app.route('/deduplicate_tables', methods=['POST'])
def deduplicate_tables():
    """
    Умное удаление дубликатов таблиц (если один и тот же архив загрузили дважды).
    Определяет дубликаты по точному совпадению количества строк, диапазону ID и chat_id.
    """
    try:
        with sqlite3.connect(DATABASE, timeout=60.0) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE '%_fts%' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '%_fts_%'")
            tables = [row[0] for row in cursor.fetchall()]
            
            seen_hashes = set()
            dropped_tables = []
            
            for table in tables:
                try:
                    cursor.execute(f"SELECT COUNT(*), MIN(id), MAX(id) FROM {table}")
                    stats = cursor.fetchone()
                    if not stats or stats[0] == 0:
                        # Удаляем пустые таблицы
                        cursor.execute(f"DROP TABLE {table}")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts_data")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts_idx")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts_docsize")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts_config")
                        dropped_tables.append(f"{table} (пустая)")
                        continue
                        
                    cursor.execute(f"SELECT DISTINCT chat_id FROM {table} LIMIT 5")
                    chat_ids = tuple([row[0] for row in cursor.fetchall()])
                    
                    table_hash = (stats[0], stats[1], stats[2], chat_ids)
                    if table_hash in seen_hashes:
                        # Нашли точный дубликат! Удаляем.
                        cursor.execute(f"DROP TABLE {table}")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts_data")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts_idx")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts_docsize")
                        cursor.execute(f"DROP TABLE IF EXISTS {table}_fts_config")
                        dropped_tables.append(table)
                    else:
                        seen_hashes.add(table_hash)
                except sqlite3.OperationalError:
                    continue # Пропускаем таблицы с другой структурой

            conn.commit()
            
        if dropped_tables:
            return jsonify({'success': f'Успешно удалено {len(dropped_tables)} дублированных таблиц: {", ".join(dropped_tables)}'})
        else:
            return jsonify({'success': 'Дублированных таблиц не найдено. База в порядке!'})
            
    except Exception as e:
        return jsonify({'error': f'Ошибка при удалении дубликатов: {e}'})

@app.route('/drop_table', methods=['POST'])
def drop_table():
    """Удаление конкретной таблицы вместе с её FTS-индексом."""
    data = request.json
    table_name = data.get('table_name', '').strip()

    # Запрещаем удалять системные/служебные таблицы
    PROTECTED = {'favorites', 'sqlite_sequence'}
    if not table_name:
        return jsonify({'error': 'Не указано имя таблицы'})
    if table_name in PROTECTED or table_name.endswith('_fts'):
        return jsonify({'error': f'Таблица «{table_name}» защищена от удаления'})

    # Проверяем, что таблица существует
    with sqlite3.connect(DATABASE, timeout=30.0) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table_name,))
        if not cursor.fetchone():
            return jsonify({'error': f'Таблица «{table_name}» не найдена'})

    try:
        with sqlite3.connect(DATABASE, timeout=60.0) as conn:
            cursor = conn.cursor()
            cursor.execute(f'DROP TABLE IF EXISTS "{table_name}"')
            cursor.execute(f'DROP TABLE IF EXISTS "{table_name}_fts"')
            cursor.execute(f'DROP TABLE IF EXISTS "{table_name}_fts_data"')
            cursor.execute(f'DROP TABLE IF EXISTS "{table_name}_fts_idx"')
            cursor.execute(f'DROP TABLE IF EXISTS "{table_name}_fts_docsize"')
            cursor.execute(f'DROP TABLE IF EXISTS "{table_name}_fts_config"')
            conn.commit()
        return jsonify({'success': f'Таблица «{table_name}» и её индексы успешно удалены'})
    except Exception as e:
        return jsonify({'error': f'Ошибка удаления: {e}'})


@app.route('/clear_uploads', methods=['POST'])
def clear_uploads():
    """Очищает папку uploads/ — удаляет все файлы (не рекурсивно)."""
    try:
        folder = os.path.abspath(app.config['UPLOAD_FOLDER'])
        if not os.path.isdir(folder):
            return jsonify({'error': f'Папка не найдена: {folder}'})
        removed = []
        errors = []
        for fname in os.listdir(folder):
            fpath = os.path.join(folder, fname)
            if os.path.isfile(fpath):
                try:
                    os.remove(fpath)
                    removed.append(fname)
                except Exception as e:
                    errors.append(f'{fname}: {e}')
        msg = f'Удалено файлов: {len(removed)}'
        if errors:
            msg += f'. Ошибки: {"; ".join(errors)}'
        return jsonify({'success': msg})
    except Exception as e:
        return jsonify({'error': f'Ошибка очистки: {e}'})


def extract_table_name(sql_query):
    match = re.search(r'FROM\s+(\w+)', sql_query, re.IGNORECASE)
    return match.group(1) if match else 'default_table'

@app.route('/details', methods=['GET'])
def details():
    id = request.args.get('id')
    table_name = request.args.get('my_table', 'default_table')  # Provide a default table name if not specified
    if id is not None:
        query = f"SELECT * FROM {table_name} WHERE ID > {int(id) - 200} AND ID <= {int(id) + 200}"
        result_data = db.execute_query(query)
        # Fetch favorites for this table
        favs = db.execute_query(f"SELECT message_id FROM favorites WHERE table_name = '{table_name}'")
        fav_ids = set(f[0] for f in favs)

        # Extract unique authors and chat_id for the attachments panel
        authors = list(set(row[3] for row in result_data if row[3]))
        chat_ids = list(set(row[1] for row in result_data if row[1]))
        chat_id = chat_ids[0] if chat_ids else ''
        return render_template('messages.html', results=result_data, selected_id=id,
                               table_name=table_name, chat_id=chat_id, authors=authors, fav_ids=fav_ids)

    return render_template('messages.html', results=[], table_name=table_name, chat_id='', authors=[], fav_ids=set())

@app.route('/toggle_favorite', methods=['POST'])
def toggle_favorite():
    data = request.json
    table_name = data.get('table_name')
    message_id = data.get('message_id')
    
    if not table_name or not message_id:
        return jsonify({'error': 'Missing parameters'}), 400
        
    try:
        with sqlite3.connect(DATABASE, timeout=30.0) as conn:
            cursor = conn.cursor()
            # check if already favorite
            cursor.execute("SELECT id FROM favorites WHERE table_name = ? AND message_id = ?", (table_name, message_id))
            is_fav = cursor.fetchone()
            
            if is_fav:
                cursor.execute("DELETE FROM favorites WHERE id = ?", (is_fav[0],))
                status = 'removed'
            else:
                # get original data
                cursor.execute(f"SELECT chat_id, author_name, message_text, message_date, attachment_links FROM {table_name} WHERE id = ?", (message_id,))
                orig = cursor.fetchone()
                if orig:
                    cursor.execute('''INSERT INTO favorites (message_id, table_name, chat_id, author_name, message_text, message_date, attachment_links)
                                    VALUES (?, ?, ?, ?, ?, ?, ?)''', (message_id, table_name, orig[0], orig[1], orig[2], orig[3], orig[4]))
                    status = 'added'
                else:
                    return jsonify({'error': 'Message not found'}), 404
            conn.commit()
            return jsonify({'success': True, 'status': status})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/favorites')
def favorites_page():
    try:
        with sqlite3.connect(DATABASE, timeout=30.0) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM favorites ORDER BY id DESC")
            results = cursor.fetchall()
        return render_template('favorites.html', results=results)
    except Exception as e:
        return f"Error: {e}"

@app.route('/search_page', methods=['GET', 'POST'])
def search_page():
    if request.method == 'POST':
        search_text = request.form['search_text']
        search_results = search_all_tables(search_text)
        return render_template('search_page.html', search_results=search_results, search_text=search_text)
    
    return render_template('search_page.html', search_results=None)
def search_all_tables(search_text):
    tables = get_table_list()  # Получаем список всех таблиц
    search_results = []

    for table in tables:
        query = f"SELECT * FROM {table} WHERE message_text LIKE ?"
        with sqlite3.connect(DATABASE) as conn:
            cursor = conn.cursor()
            cursor.execute(query, (search_text,))
            results = cursor.fetchall()
            if results:
                search_results.append({'table': table, 'results': results})

    return search_results

@app.route('/search_page_fts', methods=['GET', 'POST'])
def search_page_fts():
    tables = get_table_list()
    from datetime import datetime
    if request.method == 'POST':
        search_text = request.form.get('search_text', '').strip()
        selected_table = request.form.get('selected_table', 'all')
        chat_id = request.form.get('chat_id', '').strip()
        author_name = request.form.get('author_name', '').strip()
        has_attachments = request.form.get('has_attachments') == 'on'
        sort_order = request.form.get('sort_order', 'DESC')
        current_limit = int(request.form.get('current_limit', 200))
        load_context = request.form.get('load_context') == 'on'
        context_count = int(request.form.get('context_count', 5))
        
        date_from = request.form.get('date_from', '').strip()
        date_to = request.form.get('date_to', '').strip()
        exclude_words = request.form.get('exclude_words', '').strip()
        exact_match = request.form.get('exact_match') == 'on'
        nsfw_sexy = request.form.get('nsfw_sexy') == 'on'
        nsfw_porn = request.form.get('nsfw_porn') == 'on'
        nsfw_classes = [c for c, on in (('sexy', nsfw_sexy), ('porn', nsfw_porn)) if on]
        sense_on = request.form.get('sense_on') == 'on'

        if selected_table == 'all' or not selected_table:
            tables_to_search = tables
        elif selected_table in tables:
            tables_to_search = [selected_table]
        else:
            tables_to_search = []
            
        flattened_metadata = []
        
        def parse_date_to_tuple(date_str):
            try:
                parts = date_str.split(' ')
                d = parts[0]
                t = parts[1] if len(parts) > 1 else '00:00'
                
                d_parts = d.split('.')
                day = int(d_parts[0])
                month = int(d_parts[1])
                year = int(d_parts[2])
                
                t_parts = t.split(':')
                hh = int(t_parts[0])
                mm = int(t_parts[1])
                return (year, month, day, hh, mm)
            except Exception:
                return (0, 0, 0, 0, 0)
                
        date_from_tuple = None
        if date_from:
            try:
                parts = date_from.split('-')
                date_from_tuple = (int(parts[0]), int(parts[1]), int(parts[2]))
            except: pass

        date_to_tuple = None
        if date_to:
            try:
                parts = date_to.split('-')
                date_to_tuple = (int(parts[0]), int(parts[1]), int(parts[2]))
            except: pass
                
        use_pymorphy = request.form.get('use_pymorphy') == 'on'
        use_pagination = request.form.get('use_pagination') == 'on'

        if not use_pagination and not search_text and selected_table == 'all':
            # Защита сервера от OOM: запрещаем отключать лимиты при пустом поиске по всем таблицам
            use_pagination = True

        search_lemmatized = ""
        exclude_parts = []
        if search_text or exclude_words:
            if use_pymorphy:
                from parser_service import lemmatize_text
                if search_text:
                    search_lemmatized = lemmatize_text(search_text)
                if exclude_words:
                    for w in exclude_words.split():
                        exclude_parts.append(lemmatize_text(w))
            else:
                if exclude_words:
                    exclude_parts = exclude_words.split()
                
        import time
        import threading
        
        total_tables = len(tables_to_search)
        tables_processed = [0]
        print_lock = threading.Lock()
        
        print(f"\n[{time.strftime('%H:%M:%S')}] Начинаю масштабированный поиск. Целей: {total_tables} таблиц. (Словарь Pymorphy3: {'ВКЛ' if use_pymorphy else 'ВЫКЛ'})")

        def process_tables_chunk(tables_chunk):
            local_results = []
            try:
                with sqlite3.connect(DATABASE, timeout=30.0) as local_conn:
                    local_cursor = local_conn.cursor()
                    for table in tables_chunk:
                        params = []
                        
                        if search_text:
                            base_query = f"SELECT {table}.id, {table}.message_date FROM {table} INNER JOIN {table}_fts ON {table}.id = {table}_fts.rowid WHERE {table}_fts MATCH ?"
                            
                            match_query = ""
                            if exact_match:
                                if use_pymorphy:
                                    match_query = f'message_text_lemma:(""{search_lemmatized}"")'
                                else:
                                    match_query = f'message_text_raw:(""{search_text}"")'
                            else:
                                if use_pymorphy:
                                    match_query = f'message_text_lemma:("{search_lemmatized}")'
                                else:
                                    match_query = f'message_text_raw:("{search_text}"*)'
                            if exclude_parts:
                                for bw in exclude_parts:
                                    if use_pymorphy:
                                        match_query += f' NOT message_text_lemma:("{bw}")'
                                    else:
                                        match_query += f' NOT message_text_raw:("{bw}")'
                                        
                            params.append(match_query.strip())
                            order_column = f"{table}_fts.rowid"
                        else:
                            base_query = f"SELECT {table}.id, {table}.message_date FROM {table} WHERE 1=1"
                            order_column = f"{table}.rowid"
                            if exclude_words:
                                for bw in exclude_words.split():
                                    base_query += f" AND {table}.message_text NOT LIKE ?"
                                    params.append(f"%{bw}%")
                            
                        if chat_id:
                            base_query += f" AND {table}.chat_id = ?"
                            params.append(chat_id)
                            
                        if author_name:
                            base_query += f" AND {table}.author_name LIKE ?"
                            params.append(f"%{author_name}%")
                            
                        if has_attachments:
                            base_query += f" AND {table}.attachment_links != '[]' AND {table}.attachment_links IS NOT NULL"
                        if nsfw_classes:
                            base_query += f" AND {table}.id IN (SELECT message_id FROM nsfw_results WHERE table_name = ? AND top_class IN ({','.join('?' * len(nsfw_classes))}))"
                            params.append(table)
                            params.extend(nsfw_classes)
                        if sense_on:
                            base_query += f" AND {table}.id IN (SELECT message_id FROM sense_results WHERE table_name = ? AND flagged = 1)"
                            params.append(table)
                            
                        # order_dir = "ASC" if sort_order == "ASC" else "DESC"
                        # if use_pagination:
                        #     base_query += f" ORDER BY {order_column} {order_dir} LIMIT ?"
                        #     params.append(current_limit + 1)
                        # else:
                        #     base_query += f" ORDER BY {order_column} {order_dir}"
                        
                        try:
                            local_cursor.execute(base_query, params)
                            results = local_cursor.fetchall()
                            for r in results:
                                date_tuple = parse_date_to_tuple(str(r[1]).strip())
                                
                                if date_from_tuple and date_tuple[:3] != (0,0,0):
                                    if date_tuple[:3] < date_from_tuple:
                                        continue
                                if date_to_tuple and date_tuple[:3] != (0,0,0):
                                    if date_tuple[:3] > date_to_tuple:
                                        continue
                                        
                                local_results.append((date_tuple, table, r[0]))
                        except Exception as e:
                            print(f"Ошибка поиска (часть 1) в {table}: {e}")
                            
                        with print_lock:
                            tables_processed[0] += 1
                            if tables_processed[0] % 100 == 0 or tables_processed[0] == total_tables:
                                print(f"[{time.strftime('%H:%M:%S')}] ... Просканировано {tables_processed[0]}/{total_tables} таблиц")
            except Exception as e:
                print(f"Сбой подключения чанка: {e}")
                
            return local_results

        flattened_metadata = []
        import math
        chunk_size = math.ceil(len(tables_to_search) / 32)
        if chunk_size == 0: chunk_size = 1
        chunks = [tables_to_search[i:i + chunk_size] for i in range(0, len(tables_to_search), chunk_size)]
        
        from concurrent.futures import ThreadPoolExecutor, as_completed
        with ThreadPoolExecutor(max_workers=16) as executor:
            future_to_chunk = {executor.submit(process_tables_chunk, chunk): chunk for chunk in chunks}
            for future in as_completed(future_to_chunk):
                res = future.result()
                if res:
                    flattened_metadata.extend(res)

        if selected_table != 'all':
            flattened_metadata.sort(key=lambda x: x[0], reverse=(sort_order == 'DESC'))
        else:
            # Сначала сортируем по дате (в нужном направлении)
            flattened_metadata.sort(key=lambda x: x[0], reverse=(sort_order == 'DESC'))
            # Затем стабильно сортируем по имени таблицы (группируем по таблицам, внутри сохраняется сортировка по дате)
            flattened_metadata.sort(key=lambda x: x[1])
        
        if use_pagination:
            has_more = len(flattened_metadata) > current_limit
            paginated_meta = flattened_metadata[:current_limit]
            total_results = current_limit if has_more else len(paginated_meta)
        else:
            has_more = False
            paginated_meta = flattened_metadata
            total_results = len(paginated_meta)
        
        paginated_results: list[dict[str, Any] | None] = [None] * len(paginated_meta)
        table_to_ids = {}
        extra_ids_to_fetch = {}
        for idx, item in enumerate(paginated_meta):
            table = item[1]
            row_id = item[2]
            table_to_ids.setdefault(table, []).append((row_id, idx))
            if load_context:
                for ctx_id in range(row_id - context_count, row_id + context_count + 1):
                    if ctx_id != row_id:
                        extra_ids_to_fetch.setdefault(table, set()).add(ctx_id)
            
        total_detail_fetches = len(table_to_ids)
        if total_detail_fetches > 0:
            print(f"[{time.strftime('%H:%M:%S')}] Подготовка результатов. Скачиваю развернутые детали из {total_detail_fetches} таблиц...")
            
        nsfw_labels = {}
        if nsfw_classes:
            with sqlite3.connect(DATABASE) as conn:
                for table, mid, top, sexy, porn in conn.execute(
                    f"SELECT table_name, message_id, top_class, sexy, porn FROM nsfw_results WHERE top_class IN ({','.join('?' * len(nsfw_classes))})",
                    nsfw_classes,
                ):
                    score = sexy if top == 'sexy' else porn
                    nsfw_labels.setdefault((table, mid), []).append(f'{top} {score or 0:.2f}')

        sense_labels = {}
        if sense_on:
            with sqlite3.connect(DATABASE) as conn:
                for table, mid, prob in conn.execute(
                    'SELECT table_name, message_id, prob FROM sense_results WHERE flagged = 1'
                ):
                    sense_labels[(table, mid)] = prob

        fetches_done = 0
        with sqlite3.connect(DATABASE) as conn:
            cursor = conn.cursor()
            for table, ids_info in table_to_ids.items():
                all_ids_for_table = set(x[0] for x in ids_info)
                if load_context and table in extra_ids_to_fetch:
                    all_ids_for_table.update(extra_ids_to_fetch[table])
                    
                ids_str = ','.join(str(x) for x in all_ids_for_table)
                try:
                    cursor.execute(f"SELECT * FROM {table} WHERE id IN ({ids_str})")
                    full_rows = {row[0]: row for row in cursor.fetchall()}
                    for row_id, global_idx in ids_info:
                        if row_id in full_rows:
                            result_item = {'table': table, 'row': full_rows[row_id]}
                            if nsfw_classes and (table, row_id) in nsfw_labels:
                                result_item['nsfw_label'] = ', '.join(nsfw_labels[(table, row_id)])
                            if sense_on and (table, row_id) in sense_labels:
                                result_item['sense_label'] = f"смысл {sense_labels[(table, row_id)] or 0:.2f}"
                            if load_context:
                                ctx = []
                                for ctx_id in range(row_id - context_count, row_id + context_count + 1):
                                    if ctx_id != row_id and ctx_id in full_rows:
                                        ctx.append(full_rows[ctx_id])
                                result_item['context'] = sorted(ctx, key=lambda x: x[0])
                            paginated_results[global_idx] = result_item
                except Exception as e:
                    print(f"Ошибка загрузки деталей (часть 2) в {table}: {e}")
                    
                fetches_done += 1
                if fetches_done % 50 == 0 or fetches_done == total_detail_fetches:
                    print(f"[{time.strftime('%H:%M:%S')}] ... Детали загружены ({fetches_done}/{total_detail_fetches})")
                    
        paginated_results = [x for x in paginated_results if x is not None]

        print(f"[{time.strftime('%H:%M:%S')}] Выдача поиска сформирована!")

        return render_template('search_page_fts.html', search_results=paginated_results, tables=tables, 
                               search_text=search_text, selected_table=selected_table, 
                               chat_id=chat_id, author_name=author_name, has_attachments=has_attachments, sort_order=sort_order,
                               current_limit=current_limit, has_more=has_more, total_results=total_results,
                               use_pymorphy=use_pymorphy, use_pagination=use_pagination,
                               load_context=load_context, context_count=context_count,
                               date_from=date_from, date_to=date_to, exclude_words=exclude_words, exact_match=exact_match,
                               nsfw_sexy=nsfw_sexy, nsfw_porn=nsfw_porn, sense_on=sense_on)
    
    return render_template('search_page_fts.html', search_results=None, tables=tables, use_pagination=True, context_count=5)


def get_table_list():
    # ponytail: only message tables have id + message_text; favorites/nsfw_results/sense_results don't,
    # and indexing them used to abort uploads with "no such column: id"
    with sqlite3.connect(DATABASE) as connection:
        cursor = connection.cursor()
        names = [r[0] for r in cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        return [n for n in names
                if not n.startswith('sqlite_')
                and {'id', 'message_text'} <= {r[1] for r in cursor.execute(f'PRAGMA table_info("{n}")')}]


def setup_fts_for_existing_tables():
    import time
    with sqlite3.connect(DATABASE, timeout=60.0) as conn:
        try:
            conn.execute('PRAGMA journal_mode=WAL;')
        except sqlite3.OperationalError:
            pass # Игнорируем блокировку: если БД занята другим процессом (например Flask reloader), WAL режим скорее всего уже активирован ранее.
        cursor = conn.cursor()
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table';")
        all_db_tables = [t[0] for t in cursor.fetchall()]
        
    valid_tables = get_table_list()
    total_start = time.time()
    with sqlite3.connect(DATABASE, timeout=60.0) as conn:
        cursor = conn.cursor()
        for table in valid_tables:
            fts_table = f"{table}_fts"
            is_old = False
            if fts_table in all_db_tables:
                cursor.execute("SELECT sql FROM sqlite_master WHERE name=?", (fts_table,))
                sql_row = cursor.fetchone()
                if sql_row and sql_row[0]:
                    sql = sql_row[0].lower()
                    if "message_text_raw" not in sql or "message_text_lemma" not in sql:
                        is_old = True
                        print(f"[{time.strftime('%H:%M:%S')}] Dropping obsolete FTS index for {table}...")
                        cursor.execute(f"DROP TABLE {fts_table}")
                    else:
                        try:
                            cursor.execute(f"SELECT COUNT(*) FROM {fts_table}")
                            fts_count = cursor.fetchone()[0]
                            
                            cursor.execute(f"SELECT COUNT(*) FROM {table}")
                            main_count = cursor.fetchone()[0]
                            
                            if fts_count == 0 and main_count > 0:
                                is_old = True
                                print(f"[{time.strftime('%H:%M:%S')}] Обнаружена пустая FTS таблица {fts_table} (вероятно после обрыва)! Пересоздаю...")
                                cursor.execute(f"DROP TABLE {fts_table}")
                        except Exception as e:
                            pass
                    
            if fts_table not in all_db_tables or is_old:
                t_start = time.time()
                print(f"[{time.strftime('%H:%M:%S')}] Начало создания лемматизированного FTS индекса для {table}...")
                cursor.execute(f'''
                    CREATE VIRTUAL TABLE IF NOT EXISTS {fts_table} USING fts5(
                        message_text_raw,
                        message_text_lemma
                    )
                ''')
                
                cursor.execute(f"SELECT id, message_text FROM {table}")
                rows = cursor.fetchall()
                if rows:
                    from concurrent.futures import ProcessPoolExecutor, as_completed
                    from parser_service import lemmatize_chunk
                    import os
                    
                    chunk_size = 10000
                    chunks = [rows[i:i + chunk_size] for i in range(0, len(rows), chunk_size)]
                    fts_data = []
                    total_rows = len(rows)
                    processed = 0
                    
                    with ProcessPoolExecutor(max_workers=os.cpu_count()) as executor:
                        futures = {executor.submit(lemmatize_chunk, chunk): chunk for chunk in chunks}
                        for future in as_completed(futures):
                            try:
                                res = future.result()
                                fts_data.extend(res)
                                processed += len(res)
                                print(f"  ... лемматизировано {processed}/{total_rows} строк ({(processed/total_rows*100):.1f}%, {(time.time()-t_start):.1f} сек)")
                            except Exception as e:
                                print(f"Ошибка при параллельной лемматизации: {e}")
                        
                    cursor.executemany(f"INSERT OR REPLACE INTO {fts_table}(rowid, message_text_raw, message_text_lemma) VALUES (?, ?, ?)", fts_data)
                print(f"[{time.strftime('%H:%M:%S')}] Индексация {table} завершена за {time.time()-t_start:.2f} сек. (строк: {len(rows) if rows else 0})")
        conn.commit()
    print(f"[{time.strftime('%H:%M:%S')}] Глобальное обновление FTS индексов завершено за {time.time()-total_start:.2f} сек.")

import multiprocessing

@app.route('/analytics', methods=['GET'])
def analytics_page():
    tables = get_table_list()
    preselected = request.args.get('table_name')
    chat_id = request.args.get('chat_id', '')
    return render_template('analytics.html', table_list=tables, preselected=preselected, chat_id=chat_id)

@app.route('/api/natasha_themes', methods=['POST'])
def natasha_themes_api():
    data = request.json
    table_name = data.get('table_name', 'all')
    chat_id_filter = data.get('chat_id', '')
    mode = data.get('mode', 'mixed')
    limit = int(data.get('limit', 250))
    
    tables_to_query = get_table_list() if table_name == 'all' else [table_name]
    texts = []

    for table in tables_to_query:
        try:
            with sqlite3.connect(DATABASE, timeout=30.0) as conn:
                cursor = conn.cursor()
                where_clause = "WHERE 1=1"
                params = []
                if chat_id_filter:
                    where_clause += " AND chat_id = ?"
                    params.append(chat_id_filter)
                
                wc_query = f"SELECT message_text FROM {table} {where_clause} AND message_text IS NOT NULL AND message_text != '' ORDER BY id DESC LIMIT 5000"
                cursor.execute(wc_query, params)
                rows = cursor.fetchall()
                for r in rows:
                    if r[0] and len(r[0]) < 2000: 
                        texts.append(r[0])
                        
                if len(texts) >= 10000:
                    break 
        except Exception as e:
            print(f"Natasha Route Error on {table}: {e}")
            continue
            
    print("Natasha API: Loaded", len(texts), "messages from DB.")
    try:
        from natasha_service import get_natasha_themes
        top_words = get_natasha_themes(texts, mode=mode, limit=limit)
        print("Natasha API: Extracted", len(top_words), "themes in mode", mode)
    except Exception as e:
        print("Natasha API Error during processing:", e)
        top_words = []
        
    return jsonify({'top_words': top_words})

@app.route('/api/natasha_themes_batch', methods=['POST'])
def natasha_themes_batch_api():
    data = request.json
    table_name = data.get('table_name', '')
    chats = data.get('chats', [])
    mode = data.get('mode', 'mixed')
    
    if not chats or not table_name:
        return jsonify({'chat_themes': {}})
        
    tables_to_query = get_table_list() if table_name == 'all' else [table_name]
    from natasha_service import get_natasha_themes
    
    results = {}
    print(f"Natasha Batch API: Processing {len(chats)} chats...")
    for chat_id in chats:
        texts = []
        for table in tables_to_query:
            try:
                conn = sqlite3.connect('messages.db')
                c = conn.cursor()
                query = f"SELECT message_text FROM {table} WHERE chat_id = ? AND message_text IS NOT NULL AND message_text != '' ORDER BY id DESC LIMIT 300"
                c.execute(query, (chat_id,))
                rows = c.fetchall()
                conn.close()
                for r in rows:
                    if r[0] and len(r[0]) < 2000:
                        texts.append(r[0])
            except Exception:
                continue
                
        if texts:
            try:
                top_words = get_natasha_themes(texts, mode=mode, limit=10)
                results[str(chat_id)] = [w['name'] for w in top_words[:8]]
            except Exception as e:
                print(f"Natasha Batch error for chat {chat_id}: {e}")
                results[str(chat_id)] = []
        else:
            results[str(chat_id)] = []
            
    print("Natasha Batch API: Done.")
    return jsonify({'chat_themes': results})

@app.route('/api/analytics_data', methods=['POST'])
def get_analytics_data():
    data = request.json
    table_name = data.get('table_name', 'all')
    chat_id_filter = data.get('chat_id', '')
    tables_to_query = get_table_list() if table_name == 'all' else [table_name]
    
    total_messages = 0
    total_files = 0
    chat_stats = {}
    author_stats = {}
    chat_participants = {}
    
    for table in tables_to_query:
        try:
            with sqlite3.connect(DATABASE, timeout=30.0) as conn:
                cursor = conn.cursor()
                
                where_clause = "WHERE 1=1"
                params = []
                if chat_id_filter:
                    where_clause += " AND chat_id = ?"
                    params.append(chat_id_filter)

                cursor.execute(f"SELECT chat_id, author_name, COUNT(*) as c FROM {table} {where_clause} AND author_name != '' AND author_name IS NOT NULL GROUP BY chat_id, author_name ORDER BY chat_id, c DESC", params)
                for row in cursor.fetchall():
                    cid, auth = row[0], row[1]
                    if cid not in chat_participants:
                        chat_participants[cid] = []
                    if auth and len(chat_participants[cid]) < 3: # top 3 authors
                        chat_participants[cid].append(auth)

                cursor.execute(f"SELECT chat_id, COUNT(*), SUM(CASE WHEN attachment_links != '[]' AND attachment_links IS NOT NULL THEN 1 ELSE 0 END) FROM {table} {where_clause} GROUP BY chat_id", params)
                for row in cursor.fetchall():
                    cid, m_cnt, f_cnt = row[0], row[1], row[2]
                    if not cid: 
                        display_name = f"Unknown ({table})"
                    else:
                        display_name = f"{cid}"
                        
                    if display_name not in chat_stats:
                        chat_stats[display_name] = {'messages': 0, 'files': 0, 'participants': []}
                    chat_stats[display_name]['messages'] += m_cnt
                    chat_stats[display_name]['files'] += (f_cnt or 0)
                    
                    if cid in chat_participants:
                        for p in chat_participants[cid]:
                            if p not in chat_stats[display_name]['participants'] and len(chat_stats[display_name]['participants']) < 3:
                                chat_stats[display_name]['participants'].append(p)
                    
                cursor.execute(f"SELECT author_name, COUNT(*) FROM {table} {where_clause} GROUP BY author_name", params)
                for row in cursor.fetchall():
                    auth, m_cnt = row[0], row[1]
                    if not auth: auth = "Unknown"
                    author_stats[auth] = author_stats.get(auth, 0) + m_cnt
        except Exception as e:
            print(f"Analytics Error on {table}: {e}")
            continue

    top_chats = []
    for k, v in sorted(chat_stats.items(), key=lambda x: x[1]['messages'], reverse=True)[:20]:
        disp = f"{k} ({', '.join(v['participants'])})" if v['participants'] else k
        top_chats.append({
            'chat_id': k, 
            'display_name': disp,
            'messages': v['messages'], 
            'files': v['files']
        })
        
    total_messages = sum(stat['messages'] for stat in chat_stats.values())
    total_files = sum(stat['files'] for stat in chat_stats.values())
    
    return jsonify({
        'total_messages': total_messages,
        'total_files': total_files,
        'total_chats': len(chat_stats),
        'top_chats': top_chats,
        'top_authors': [{'author_name': k, 'messages': v} for k, v in sorted(author_stats.items(), key=lambda x: x[1], reverse=True)[:15]]
    })

@app.route('/api/dialog_dynamics', methods=['POST'])
def get_dialog_dynamics():
    data = request.json
    table_name = data.get('table_name', 'all')
    author_name = data.get('author_name', '')
    
    tables_to_query = get_table_list() if table_name == 'all' else [table_name]
    
    target_chat_id = None
    target_chat_display = None
    
    # Find the largest chat containing the specific author
    if author_name:
        for table in tables_to_query:
            try:
                with sqlite3.connect(DATABASE, timeout=30.0) as conn:
                    cursor = conn.cursor()
                    cursor.execute(f"SELECT chat_id, COUNT(*) as c FROM {table} WHERE author_name = ? GROUP BY chat_id ORDER BY c DESC LIMIT 1", (author_name,))
                    row = cursor.fetchone()
                    if row:
                        target_chat_id = row[0]
                        # get participants to build display name
                        cursor.execute(f"SELECT DISTINCT author_name FROM {table} WHERE chat_id = ? LIMIT 3", (target_chat_id,))
                        parts = [r[0] for r in cursor.fetchall() if r[0]]
                        target_chat_display = f"{target_chat_id} ({', '.join(parts)})" if parts else target_chat_id
                        break
            except Exception:
                continue
                
    if not target_chat_id:
        return jsonify({'error': 'Chat not found'})
        
    messages = []
    for table in tables_to_query:
        try:
            with sqlite3.connect(DATABASE, timeout=30.0) as conn:
                cursor = conn.cursor()
                cursor.execute(f"SELECT author_name, message_date FROM {table} WHERE chat_id = ? ORDER BY id ASC", (target_chat_id,))
                messages.extend(cursor.fetchall())
        except Exception:
            pass
            
    # Sort by date for proper calculation
    messages.sort(key=lambda x: str(x[1]) if x[1] else "")
    
    initiators = {}
    response_times = {}
    prev_author = None
    prev_time = None
    
    for author, date_str in messages:
        dt = robust_parse_date(date_str)
        if dt is None: continue
            
        if prev_time is not None:
            delta = (dt - prev_time).total_seconds()
            
            # Initiation: > 12h silence
            if delta > 12 * 3600:
                initiators[author] = initiators.get(author, 0) + 1
            # Response Speed: switch of authors
            elif author != prev_author and prev_author is not None:
                if author not in response_times:
                    response_times[author] = {'total': 0, 'count': 0}
                if 0 <= delta < 24 * 3600:
                    response_times[author]['total'] += delta
                    response_times[author]['count'] += 1
        else:
            # First message ever is an initiation
            initiators[author] = initiators.get(author, 0) + 1
            
        prev_author = author
        prev_time = dt
        
    avg_response = {
        k: round(v['total'] / v['count'] / 60, 1) # in minutes
        for k, v in response_times.items() if v['count'] > 0
    }
    
    return jsonify({
        'chat_name': target_chat_display,
        'initiators': initiators,
        'avg_response_time': avg_response
    })

if __name__ == '__main__':
    _nsfw_selfcheck()
    _fix_selfcheck()
    print("🚀 Сервер запущен. FTS-индексация теперь запускается вручную из интерфейса!")
    app.run(debug=True, use_reloader=False, threaded=True)
