"""Арена: ChatGPT, Claude и судья. Версия для Vercel (данные хранятся в Redis).
Локально без Redis работает в памяти, только для проверки."""
import json, os, random, re, time, uuid
import requests
from dotenv import load_dotenv
from flask import Flask, Response, g, jsonify, render_template_string, request, stream_with_context
from werkzeug.security import check_password_hash, generate_password_hash

load_dotenv()
app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 4 * 1024 * 1024  # у Vercel лимит тела запроса 4,5 МБ
OPENAI_KEY = os.getenv("OPENAI_API_KEY", "")
ANTHROPIC_KEY = os.getenv("ANTHROPIC_API_KEY", "")
OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-4o")
OPENAI_SEARCH_MODEL = os.getenv("OPENAI_SEARCH_MODEL", "gpt-4o-search-preview")
CLAUDE_MODEL = os.getenv("CLAUDE_MODEL", "claude-sonnet-5-5")
IMAGE_MODEL = os.getenv("IMAGE_MODEL", "gpt-image-1")
SITE_PASSWORD = os.getenv("SITE_PASSWORD", "")
RATE_PER_MIN = int(os.getenv("RATE_PER_MIN", "10"))
DAILY_LIMIT = int(os.getenv("DAILY_LIMIT", "150"))
MAX_CHARS = int(os.getenv("MAX_CHARS", "20000"))
TRUST_PROXY = os.getenv("TRUST_PROXY", "1") == "1"
SECURE_COOKIE = os.getenv("SECURE_COOKIE", "1") == "1"


# ---------- хранилище: Upstash Redis (или память для локальной проверки) ----------
class Mem:
    def __init__(s): s.kv, s.z, s.h = {}, {}, {}
    def get(s, k): return s.kv.get(k)
    def set(s, k, v): s.kv[k] = v
    def delete(s, k): s.kv.pop(k, None)
    def incr(s, k, ttl): s.kv[k] = int(s.kv.get(k, 0)) + 1; return s.kv[k]
    def zadd(s, k, sc, m): s.z.setdefault(k, {})[m] = sc
    def zrev(s, k): return [m for m, _ in sorted(s.z.get(k, {}).items(), key=lambda x: -x[1])]
    def zrem(s, k, m): s.z.get(k, {}).pop(m, None)
    def hset(s, k, f, v): s.h.setdefault(k, {})[f] = v
    def hmget(s, k, fs): return [s.h.get(k, {}).get(f) for f in fs]
    def hdel(s, k, f): s.h.get(k, {}).pop(f, None)


class Redis:
    def __init__(s, url, token):
        s.url, s.hd = url.rstrip("/"), {"Authorization": "Bearer " + token}

    def pipe(s, cmds):
        r = requests.post(s.url + "/pipeline", headers=s.hd, timeout=15, json=[[str(x) for x in c] for c in cmds])
        r.raise_for_status()
        out = []
        for x in r.json():
            if x.get("error"):
                raise RuntimeError(x["error"])
            out.append(x["result"])
        return out

    def cmd(s, *c): return s.pipe([c])[0]
    def get(s, k): return s.cmd("GET", k)
    def set(s, k, v): s.cmd("SET", k, v)
    def delete(s, k): s.cmd("DEL", k)
    def incr(s, k, ttl): return int(s.pipe([("INCR", k), ("EXPIRE", k, ttl)])[0])
    def zadd(s, k, sc, m): s.cmd("ZADD", k, sc, m)
    def zrev(s, k): return s.cmd("ZREVRANGE", k, 0, -1)
    def zrem(s, k, m): s.cmd("ZREM", k, m)
    def hset(s, k, f, v): s.cmd("HSET", k, f, v)
    def hmget(s, k, fs): return s.cmd("HMGET", k, *fs) if fs else []
    def hdel(s, k, f): s.cmd("HDEL", k, f)


_u = os.getenv("UPSTASH_REDIS_REST_URL") or os.getenv("KV_REST_API_URL")
_t = os.getenv("UPSTASH_REDIS_REST_TOKEN") or os.getenv("KV_REST_API_TOKEN")
store = Redis(_u, _t) if _u and _t else Mem()


# ---------- пароль, посетители, лимиты ----------
def too_many(key):
    try:
        if store.incr(f"rl:{key}:{int(time.time() // 60)}", 120) > RATE_PER_MIN:
            return "Слишком много запросов. Подождите минуту."
        if store.incr(f"dl:{key}:{time.strftime('%Y-%m-%d')}", 172800) > DAILY_LIMIT:
            return "Дневной лимит запросов исчерпан. Возвращайтесь завтра."
    except Exception:
        return "Хранилище временно недоступно. Попробуйте позже."


@app.before_request
def gate():
    if SITE_PASSWORD:
        a = request.authorization
        if not a or a.password != SITE_PASSWORD:
            return Response("Нужен пароль", 401, {"WWW-Authenticate": 'Basic realm="Arena"'})
    g.vid = request.cookies.get("vid") or uuid.uuid4().hex
    ip = (request.headers.get("X-Forwarded-For", "").split(",")[0].strip() if TRUST_PROXY else "") or request.remote_addr
    if request.method == "POST" and request.path in ("/api/stream", "/api/judge", "/api/image", "/api/login", "/api/register"):
        for key in ("v:" + g.vid, "ip:" + ip):
            msg = too_many(key)
            if msg:
                return Response(msg, 429, mimetype="text/plain; charset=utf-8")


@app.after_request
def set_cookie(resp):
    if g.get("vid") and request.cookies.get("vid") != g.vid:
        resp.set_cookie("vid", g.vid, max_age=60 * 60 * 24 * 365, httponly=True, samesite="Lax", secure=SECURE_COOKIE)
    return resp


# ---------- конвертация сообщений (текст + вложения) ----------
def to_openai(m):
    text, parts = m["content"], []
    for a in m.get("att", []):
        if not a.get("data"):
            text += f"\n\n[Файл {a['name']} был прикреплён ранее и сейчас недоступен]"
            continue
        if a["kind"] == "image":
            parts.append({"type": "image_url", "image_url": {"url": f"data:{a['mt']};base64,{a['data']}"}})
        elif a["kind"] == "pdf":
            parts.append({"type": "file", "file": {"filename": a["name"], "file_data": f"data:application/pdf;base64,{a['data']}"}})
        else:
            text += f"\n\n[Файл {a['name']}]\n{a['data']}"
    if not parts:
        return {"role": m["role"], "content": text}
    return {"role": m["role"], "content": parts + [{"type": "text", "text": text}]}


def to_claude(m):
    text, parts = m["content"], []
    for a in m.get("att", []):
        if not a.get("data"):
            text += f"\n\n[Файл {a['name']} был прикреплён ранее и сейчас недоступен]"
            continue
        if a["kind"] == "image":
            parts.append({"type": "image", "source": {"type": "base64", "media_type": a["mt"], "data": a["data"]}})
        elif a["kind"] == "pdf":
            parts.append({"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": a["data"]}})
        else:
            text += f"\n\n[Файл {a['name']}]\n{a['data']}"
    if not parts:
        return {"role": m["role"], "content": text}
    return {"role": m["role"], "content": parts + [{"type": "text", "text": text}]}


# ---------- потоковые ответы ----------
def stream_gpt(msgs, system, search):
    if not OPENAI_KEY:
        yield "[Нет OPENAI_API_KEY в .env]"; return
    m = ([{"role": "system", "content": system}] if system else []) + [to_openai(x) for x in msgs]
    body = {"model": OPENAI_SEARCH_MODEL if search else OPENAI_MODEL, "messages": m, "stream": True}
    if search:
        body["web_search_options"] = {}
    r = requests.post("https://api.openai.com/v1/chat/completions", json=body, stream=True, timeout=300,
                      headers={"Authorization": f"Bearer {OPENAI_KEY}"})
    if r.status_code != 200:
        yield f"[Ошибка OpenAI {r.status_code}: {r.text[:300]}]"; return
    for line in r.iter_lines():
        if line.startswith(b"data: ") and line[6:] != b"[DONE]":
            d = json.loads(line[6:])
            if d.get("choices") and d["choices"][0]["delta"].get("content"):
                yield d["choices"][0]["delta"]["content"]


def stream_claude(msgs, system, search):
    if not ANTHROPIC_KEY:
        yield "[Нет ANTHROPIC_API_KEY в .env]"; return
    body = {"model": CLAUDE_MODEL, "max_tokens": 4000, "stream": True, "messages": [to_claude(x) for x in msgs]}
    if system:
        body["system"] = system
    if search:
        body["tools"] = [{"type": "web_search_20250305", "name": "web_search", "max_uses": 5}]
    r = requests.post("https://api.anthropic.com/v1/messages", json=body, stream=True, timeout=300,
                      headers={"x-api-key": ANTHROPIC_KEY, "anthropic-version": "2023-06-01"})
    if r.status_code != 200:
        yield f"[Ошибка Anthropic {r.status_code}: {r.text[:300]}]"; return
    for line in r.iter_lines():
        if line.startswith(b"data: "):
            d = json.loads(line[6:])
            if d.get("type") == "content_block_delta" and d["delta"].get("type") == "text_delta":
                yield d["delta"]["text"]


@app.post("/api/stream")
def api_stream():
    d = request.get_json()
    if d["model"] not in ("gpt", "claude") or any(len(m.get("content", "")) > MAX_CHARS for m in d["messages"]):
        return Response("Сообщение слишком длинное или неверный запрос", 400, mimetype="text/plain; charset=utf-8")
    fn = stream_gpt if d["model"] == "gpt" else stream_claude
    system = d.get("system", "")
    try:
        mem = [m["text"] for m in json.loads(store.get(f"mem:{g.vid}") or "[]")]
    except Exception:
        mem = []
    if mem:
        system += "\n\nФакты о пользователе, которые он просил запомнить:\n- " + "\n- ".join(mem)
    gen = fn(d["messages"], system, d.get("search", False))
    return Response(stream_with_context(gen), mimetype="text/plain; charset=utf-8",
                    headers={"X-Accel-Buffering": "no", "Cache-Control": "no-cache"})


@app.post("/api/judge")
def api_judge():
    d = request.get_json()
    pair = [("GPT", d["gpt"]), ("Claude", d["claude"])]
    random.shuffle(pair)
    labels = {"A": pair[0][0], "B": pair[1][0]}
    prompt = (f"Вопрос пользователя:\n{d['question']}\n\nОтвет A:\n{pair[0][1]}\n\nОтвет B:\n{pair[1][1]}\n\n"
              "Ты беспристрастный судья. Оцени точность, полезность, ясность и полноту. Верни ТОЛЬКО JSON без markdown: "
              '{"winner":"A"|"B"|"tie","score_a":0-10,"score_b":0-10,"reason":"2-3 предложения по-русски"}')
    raw = "".join(stream_claude([{"role": "user", "content": prompt}], "", False))
    try:
        j = json.loads(re.search(r"\{.*\}", raw, re.S).group(0))
    except Exception:
        return jsonify(winner="tie", reason=raw, scores={})
    return jsonify(winner=labels.get(j.get("winner"), "tie"), reason=j.get("reason", ""),
                   scores={labels["A"]: j.get("score_a"), labels["B"]: j.get("score_b")})


# ---------- история чатов (у каждого посетителя свои) ----------
EMPTY = {"gpt": [], "claude": [], "judge": None, "tlog": [], "thist": [], "wins": {}}
ck = lambda cid: f"chat:{g.vid}:{cid}"


def strip(d):  # картинки и PDF в базе не храним, текстовые файлы обрезаем
    msgs = d.get("gpt", []) + d.get("claude", []) + d.get("thist", []) + d.get("tlog", [])
    for m in msgs:
        for a in m.get("att", []) or []:
            a["data"] = a.get("data", "")[:20000] if a.get("kind") == "text" else ""


@app.get("/api/chats")
def chats_list():
    ids = store.zrev(f"chats:{g.vid}")
    titles = store.hmget(f"titles:{g.vid}", ids)
    return jsonify([{"id": i, "title": t or "Новый чат"} for i, t in zip(ids, titles)])


@app.post("/api/chats")
def chats_new():
    cid = uuid.uuid4().hex[:10]
    store.set(ck(cid), json.dumps(EMPTY))
    store.zadd(f"chats:{g.vid}", time.time(), cid)
    store.hset(f"titles:{g.vid}", cid, "Новый чат")
    return jsonify(id=cid, title="Новый чат", **EMPTY)


@app.get("/api/chats/<cid>")
def chats_get(cid):
    raw = store.get(ck(cid))
    if not raw:
        return "", 404
    return jsonify(id=cid, title=store.hmget(f"titles:{g.vid}", [cid])[0] or "Новый чат", **json.loads(raw))


@app.put("/api/chats/<cid>")
def chats_save(cid):
    if not store.get(ck(cid)):
        return "", 404
    d = request.get_json(); title = str(d.pop("title", "Новый чат"))[:80]; d.pop("id", None)
    strip(d)
    store.set(ck(cid), json.dumps(d))
    store.zadd(f"chats:{g.vid}", time.time(), cid)
    store.hset(f"titles:{g.vid}", cid, title)
    return jsonify(ok=True)


@app.delete("/api/chats/<cid>")
def chats_del(cid):
    store.delete(ck(cid)); store.zrem(f"chats:{g.vid}", cid); store.hdel(f"titles:{g.vid}", cid)
    return jsonify(ok=True)


# ---------- аккаунты ----------
@app.get("/api/me")
def me():
    return jsonify(name=store.get(f"vid2name:{g.vid}"))


@app.post("/api/register")
def register():
    d = request.get_json() or {}
    name, pw = str(d.get("name", "")).strip()[:30], str(d.get("password", ""))
    if len(name) < 3 or len(pw) < 6:
        return jsonify(error="Имя от 3 символов, пароль от 6"), 400
    if store.get(f"vid2name:{g.vid}"):
        return jsonify(error="Вы уже вошли. Сначала выйдите."), 400
    if store.get(f"user:{name.lower()}"):
        return jsonify(error="Это имя занято"), 400
    store.set(f"user:{name.lower()}", json.dumps({"pw": generate_password_hash(pw), "vid": g.vid}))
    store.set(f"vid2name:{g.vid}", name)
    return jsonify(ok=True)


@app.post("/api/login")
def login():
    d = request.get_json() or {}
    raw = store.get(f"user:{str(d.get('name', '')).strip().lower()}")
    u = json.loads(raw) if raw else None
    if not u or not check_password_hash(u["pw"], str(d.get("password", ""))):
        return jsonify(error="Неверное имя или пароль"), 400
    g.vid = u["vid"]
    return jsonify(ok=True)


@app.post("/api/logout")
def logout():
    g.vid = uuid.uuid4().hex
    return jsonify(ok=True)


# ---------- память ----------
def mem_get(): return json.loads(store.get(f"mem:{g.vid}") or "[]")


@app.get("/api/memory")
def mem_list():
    return jsonify(mem_get())


@app.post("/api/memory")
def mem_add():
    t = str((request.get_json() or {}).get("text", "")).strip()[:300]
    items = mem_get()
    if not t or len(items) >= 30:
        return jsonify(error="Пусто или больше 30 фактов"), 400
    items.append({"id": int(time.time() * 1000), "text": t})
    store.set(f"mem:{g.vid}", json.dumps(items))
    return jsonify(ok=True)


@app.delete("/api/memory/<int:mid>")
def mem_del(mid):
    store.set(f"mem:{g.vid}", json.dumps([m for m in mem_get() if m["id"] != mid]))
    return jsonify(ok=True)


# ---------- картинки ----------
@app.post("/api/image")
def api_image():
    if not OPENAI_KEY:
        return jsonify(error="Нет OPENAI_API_KEY в .env"), 400
    p = str((request.get_json() or {}).get("prompt", ""))[:2000]
    r = requests.post("https://api.openai.com/v1/images/generations", timeout=180,
                      headers={"Authorization": f"Bearer {OPENAI_KEY}"},
                      json={"model": IMAGE_MODEL, "prompt": p, "size": "1024x1024"})
    if r.status_code != 200:
        return jsonify(error=f"Ошибка OpenAI {r.status_code}: {r.text[:200]}"), 502
    d = r.json()["data"][0]
    return jsonify(url=f"data:image/png;base64,{d['b64_json']}" if d.get("b64_json") else d.get("url"))


PAGE = r'''<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Арена: GPT, Claude и судья</title>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Bricolage+Grotesque:opsz,wght@12..96,400;12..96,600;12..96,800&display=swap">
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/styles/github-dark.min.css">
<script src="https://cdnjs.cloudflare.com/ajax/libs/marked/12.0.2/marked.min.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/dompurify/3.1.6/purify.min.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js"></script>
<style>
:root{color-scheme:dark;--bg:#000;--panel:#0D0F0E;--ink:#E9EFEA;--mute:#8C9992;--line:#252B28;--gpt:#3FCFA8;--claude:#C98DE0;--judge:#EBAA3C;--r:14px}
*{box-sizing:border-box}html,body{height:100%;margin:0}
body{font-family:"Bricolage Grotesque",system-ui,sans-serif;background:var(--bg);color:var(--ink);display:grid;grid-template-columns:250px 1fr}
button,textarea,input{font:inherit;color:inherit}
:focus-visible{outline:2px solid var(--ink);outline-offset:2px}
aside{border-right:1px solid var(--line);display:flex;flex-direction:column;min-height:0;padding:14px;gap:10px}
aside h1{font-size:20px;font-weight:800;margin:0 0 4px;letter-spacing:-.02em}
.new{border:0;background:var(--ink);color:var(--bg);border-radius:10px;padding:9px;cursor:pointer;font-weight:600}
#chats{flex:1;overflow:auto;display:flex;flex-direction:column;gap:2px}
.ch{display:flex;align-items:center;border-radius:8px;padding:7px 9px;cursor:pointer;font-size:14px;gap:6px}
.ch span{flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.ch.on{background:var(--line);font-weight:600}.ch button{border:0;background:none;color:var(--mute);cursor:pointer}
details{font-size:13px;border-top:1px solid var(--line);padding-top:8px}
details summary{cursor:pointer;font-weight:600}
details label{display:block;margin-top:8px;color:var(--mute)}
details textarea{width:100%;color:var(--ink);height:60px;margin-top:3px;border:1px solid var(--line);border-radius:8px;padding:6px;background:var(--panel);resize:vertical}
main{display:flex;flex-direction:column;min-height:0;min-width:0}
header{padding:12px 20px;border-bottom:1px solid var(--line)}
nav{display:inline-flex;gap:4px;background:var(--line);padding:3px;border-radius:10px}
nav button{border:0;background:none;padding:7px 16px;border-radius:8px;cursor:pointer;color:var(--mute)}
nav button[aria-selected=true]{background:var(--panel);color:var(--ink);font-weight:600}
.view{flex:1;min-height:0;display:none;flex-direction:column}.view.on{display:flex}
.cols{flex:1;min-height:0;display:grid;grid-template-columns:1fr 1fr .8fr;gap:12px;padding:12px 20px}
.win{background:var(--panel);border:2px solid var(--line);border-radius:var(--r);display:flex;flex-direction:column;min-height:0;transition:border-color .3s}
.win.best{border-color:var(--judge)}
.win h2{margin:0;padding:11px 16px;font-size:15px;font-weight:600;border-bottom:1px solid var(--line);display:flex;justify-content:space-between}
.win h2 i{font-style:normal;color:var(--mute);font-weight:400;font-size:12px}
.gpt h2{color:var(--gpt)}.claude h2{color:var(--claude)}.judge h2{color:var(--judge)}
.log{flex:1;overflow:auto;padding:14px 16px;display:flex;flex-direction:column;gap:12px}
.msg{line-height:1.55;font-size:15px;overflow-wrap:anywhere}
.msg p{margin:.4em 0}.msg table{border-collapse:collapse}.msg td,.msg th{border:1px solid var(--line);padding:4px 8px}
.msg.user{align-self:flex-end;background:var(--bg);padding:8px 12px;border-radius:12px;max-width:85%;white-space:pre-wrap}
.msg.wait{color:var(--mute)}
.chip{display:inline-block;background:var(--line);border-radius:6px;padding:2px 8px;font-size:12px;margin:0 4px 4px 0}
.msg pre{position:relative;background:#050606;border:1px solid var(--line);border-radius:10px;padding:10px;overflow:auto}
.msg code{font-size:13px}.msg :not(pre)>code{background:var(--bg);padding:1px 5px;border-radius:5px}
.cp{position:absolute;right:6px;top:6px;border:1px solid var(--line);background:var(--panel);border-radius:6px;font-size:12px;padding:2px 8px;cursor:pointer}
.empty{color:var(--mute);margin:auto;text-align:center;font-size:14px;max-width:26ch}
.score{display:flex;gap:10px;margin:8px 0}.score span{flex:1;background:var(--bg);border-radius:10px;padding:8px;text-align:center;font-size:13px;color:var(--mute)}
.score b{display:block;font-size:24px;color:var(--ink)}.verdict{font-weight:800;font-size:18px;color:var(--judge)}
.bar{padding:0 20px 16px}.files{display:flex;flex-wrap:wrap;margin-bottom:6px}
.row{display:flex;gap:8px}
textarea#q{flex:1;resize:none;padding:12px 14px;border:2px solid var(--line);border-radius:var(--r);background:var(--panel);height:52px}
.btn{border:0;border-radius:var(--r);background:var(--ink);color:var(--bg);font-weight:600;padding:0 20px;cursor:pointer}
.btn.alt{background:var(--panel);color:var(--ink);border:2px solid var(--line)}
.btn.on{background:var(--gpt);color:#000;border-color:var(--gpt)}
.thread{flex:1;overflow:auto;padding:16px 20px;display:flex;flex-direction:column;gap:14px;max-width:960px;width:100%;margin:0 auto}
.card{background:var(--panel);border:1px solid var(--line);border-left:5px solid var(--line);border-radius:12px;padding:12px 16px;min-width:0}
.card small{display:block;font-weight:600;margin-bottom:4px}
.card.gpt{border-left-color:var(--gpt)}.card.gpt small{color:var(--gpt)}
.card.claude{border-left-color:var(--claude)}.card.claude small{color:var(--claude)}
.card.merged{border-left-color:var(--judge);background:#16120A}.card.merged small{color:var(--judge)}
.two{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-bottom:12px}
@media(max-width:900px){body{grid-template-columns:1fr}aside{display:none}.cols{display:flex;flex-direction:column;overflow:auto}.win{min-height:320px}.two{grid-template-columns:1fr}}
@media(prefers-reduced-motion:reduce){*{transition:none!important}}
[data-theme=light]{color-scheme:light;--bg:#ECEFE9;--panel:#F8FAF6;--ink:#1D2B26;--mute:#6A7A73;--line:#D2D9D2;--gpt:#0E7C66;--claude:#7A3E8E;--judge:#B9770E}
[data-theme=light] .card.merged{background:#FBF5E8}[data-theme=light] .btn.on{color:#fff}
.small{border:1px solid var(--line);background:var(--panel);border-radius:8px;padding:5px 10px;cursor:pointer;font-size:13px}
#acc{display:flex;align-items:center;gap:8px;font-size:14px;justify-content:space-between}
#srch,#memIn,dialog input{width:100%;border:1px solid var(--line);border-radius:8px;padding:7px 9px;background:var(--panel);margin:2px 0}
#mem div{display:flex;gap:6px;align-items:flex-start;padding:3px 0}#mem span{flex:1}
#mem button{border:0;background:none;color:var(--mute);cursor:pointer}
.tools{display:flex;gap:6px;margin-top:-6px}.tools button{border:0;background:none;color:var(--mute);font-size:12px;cursor:pointer;padding:2px 4px}
.tools button:hover{color:var(--ink)}
dialog{border:1px solid var(--line);border-radius:var(--r);background:var(--panel);color:var(--ink);padding:18px;max-width:92vw}
dialog::backdrop{background:#000a}#prev{width:min(980px,94vw)}
#prevFrame{width:100%;height:70vh;border:1px solid var(--line);border-radius:10px;background:#fff;margin-top:8px}
.dh{display:flex;justify-content:space-between;align-items:center}#ae{color:#E5534B;min-height:1.2em;font-size:13px}
.btn.on.mic{background:#E5534B;border-color:#E5534B;color:#fff}
</style>
</head>
<body>
<aside>
  <h1>Арена</h1>
  <div id="acc"></div>
  <button class="new" id="newChat">Новый чат</button>
  <input id="srch" placeholder="Поиск по чатам">
  <div id="chats"></div>
  <details>
    <summary>Настройки</summary>
    <label>Память: факты о вас, их знают обе модели</label>
    <div id="mem"></div>
    <input id="memIn" placeholder="Например: я учу английский для IELTS">
    <button class="small" id="memAdd">Запомнить</button>
    <div style="margin-top:10px;display:flex;gap:6px"><button class="small" id="theme">Тема</button><button class="small" id="exp">Скачать чат</button></div>
    <label>Инструкция для ChatGPT<textarea id="sysG"></textarea></label>
    <label>Инструкция для Claude<textarea id="sysC"></textarea></label>
  </details>
</aside>
<main>
  <header><nav role="tablist">
    <button role="tab" aria-selected="true" data-tab="arena">Дуэль с судьёй</button>
    <button role="tab" aria-selected="false" data-tab="together">Вместе</button>
  </nav></header>
  <section class="view on" id="arena"><div class="cols">
    <div class="win gpt" id="wGpt"><h2>ChatGPT <i>{{gm}}</i></h2><div class="log" id="gptLog"></div></div>
    <div class="win claude" id="wClaude"><h2>Claude <i>{{cm}}</i></h2><div class="log" id="claudeLog"></div></div>
    <div class="win judge"><h2>Судья</h2><div class="log" id="judgeLog"></div></div>
  </div></section>
  <section class="view" id="together"><div class="thread" id="thread"></div></section>
  <div class="bar">
    <div class="files" id="files"></div>
    <div class="row">
      <input type="file" id="file" multiple hidden accept="image/*,.pdf,.txt,.md,.csv,.json,.py,.js,.html,.css,.ts">
      <button class="btn alt" id="attach" title="Прикрепить файл">Файл</button>
      <button class="btn alt" id="web" aria-pressed="false" title="Поиск в интернете">Поиск</button>
      <button class="btn alt" id="img" title="Нарисовать картинку по тексту">Картинка</button>
      <button class="btn alt" id="mic" title="Диктовать голосом">Голос</button>
      <textarea id="q" placeholder="Ваш вопрос"></textarea>
      <button class="btn" id="send">Спросить</button>
    </div>
  </div>
</main>
<dialog id="auth"><div class="dh"><b>Аккаунт</b><button class="small" id="authX">Закрыть</button></div>
  <input id="an" placeholder="Имя (от 3 символов)" autocomplete="username"><input id="ap" type="password" placeholder="Пароль (от 6 символов)" autocomplete="current-password">
  <div id="ae"></div><div style="display:flex;gap:8px"><button class="btn" style="padding:9px 16px" id="doLogin">Войти</button><button class="btn alt" style="padding:9px 16px" id="doReg">Создать аккаунт</button></div></dialog>
<dialog id="prev"><div class="dh"><b>Предпросмотр</b><button class="small" id="prevX">Закрыть</button></div><iframe id="prevFrame" sandbox="allow-scripts"></iframe></dialog>
<script>
const $=id=>document.getElementById(id);
const S={chats:[],cur:null,files:[],busy:false,search:false,tab:'arena',ctl:null};
const LS=(k,v)=>v===undefined?localStorage.getItem(k)||'':localStorage.setItem(k,v);
$('sysG').value=LS('sysG');$('sysC').value=LS('sysC');
$('sysG').oninput=e=>LS('sysG',e.target.value);$('sysC').oninput=e=>LS('sysC',e.target.value);
const api=(u,m='GET',b)=>fetch(u,{method:m,headers:{'Content-Type':'application/json'},body:b?JSON.stringify(b):undefined}).then(r=>r.json());

/* markdown + код */
marked.setOptions({breaks:true});
function md(t){
  const d=document.createElement('div');d.innerHTML=DOMPurify.sanitize(marked.parse(t||''));
  d.querySelectorAll('pre').forEach(p=>{const c=p.querySelector('code');if(c)hljs.highlightElement(c);
    const b=document.createElement('button');b.className='cp';b.dataset.act='copy';b.textContent='Копировать';p.append(b);
    if(c&&/language-html/.test(c.className)){const v=document.createElement('button');v.className='cp';v.dataset.act='view';v.style.right='100px';v.textContent='Просмотр';p.append(v)}});
  return d.innerHTML;
}
const attHtml=a=>(a||[]).map(x=>`<span class="chip">${x.name.replace(/[<>&]/g,'')}</span>`).join('');
function addMsg(log,role,text,att){
  const e=log.querySelector('.empty');if(e)e.remove();
  const d=document.createElement('div');d.className='msg '+(role==='user'?'user':'');
  if(role==='user')d.innerHTML=attHtml(att)+(att&&att.length?'<br>':'')+text.replace(/[<>&]/g,c=>({'<':'&lt;','>':'&gt;','&':'&amp;'}[c]));
  else{d.innerHTML=md(text);if(text)decorate(d)}
  log.append(d);log.scrollTop=log.scrollHeight;return d;
}
const emptyMsg=(log,t)=>log.innerHTML=`<p class="empty">${t}</p>`;

/* потоковый запрос */
const lite=m=>({...m,att:(m.att||[]).map(a=>a.kind==='text'?a:{...a,data:''})});
async function stream(model,messages,system,onText){
  const r=await fetch('/api/stream',{method:'POST',headers:{'Content-Type':'application/json'},signal:S.ctl.signal,
    body:JSON.stringify({model,messages:messages.map((m,i)=>i===messages.length-1?m:lite(m)),system,search:S.search})});
  const rd=r.body.getReader(),dec=new TextDecoder();let t='';
  while(true){const {done,value}=await rd.read();if(done)break;t+=dec.decode(value,{stream:true});onText(t)}
  return t;
}
async function run(model,hist,system,log){
  const el=addMsg(log,'assistant','');el.classList.add('wait');el.textContent='Думает…';
  try{const t=await stream(model,hist,system,t=>{el.classList.remove('wait');el.innerHTML=md(t);log.scrollTop=log.scrollHeight});
    decorate(el);return t;}catch(e){el.textContent=e.name==='AbortError'?'[Остановлено]':'[Ошибка: '+e.message+']';return el.textContent}
}

/* чаты */
async function loadList(){S.chats=await api('/api/chats');
  $('chats').innerHTML='';S.chats.filter(c=>c.title.toLowerCase().includes($('srch').value.toLowerCase())).forEach(c=>{const d=document.createElement('div');d.className='ch'+(S.cur&&S.cur.id===c.id?' on':'');
    d.innerHTML=`<span></span><button title="Удалить">✕</button>`;d.firstChild.textContent=c.title;
    d.onclick=()=>openChat(c.id);d.querySelector('button').onclick=async e=>{e.stopPropagation();await api('/api/chats/'+c.id,'DELETE');
      if(S.cur&&S.cur.id===c.id)S.cur=null;await boot()};$('chats').append(d)})}
async function openChat(id){S.cur=await api('/api/chats/'+id);render();loadList()}
async function newChat(){S.cur=await api('/api/chats','POST');render();loadList()}
const save=()=>api('/api/chats/'+S.cur.id,'PUT',S.cur).then(loadList);
function render(){
  const c=S.cur;emptyMsg($('gptLog'),'Задайте вопрос, ответ появится здесь');emptyMsg($('claudeLog'),'Задайте вопрос, ответ появится здесь');
  emptyMsg($('judgeLog'),'Судья выберет лучший ответ после того, как оба ответят');
  $('wGpt').classList.remove('best');$('wClaude').classList.remove('best');
  c.gpt.forEach(m=>addMsg($('gptLog'),m.role,m.content,m.att));c.claude.forEach(m=>addMsg($('claudeLog'),m.role,m.content,m.att));
  if(c.judge)showJudge(c.judge);
  const th=$('thread');th.innerHTML=c.tlog.length?'':'<p class="empty">Здесь отвечают оба сразу, а ниже появляется один объединённый ответ</p>';
  c.tlog.forEach(t=>{const b=document.createElement('div');th.append(b);b.innerHTML=`<div class="msg user" style="margin-left:auto;width:fit-content">${attHtml(t.att)} ${t.q.replace(/[<>&]/g,'')}</div>`;
    const x=document.createElement('div');x.innerHTML=tHtml(t);th.append(x);x.querySelectorAll('.card .msg').forEach(decorate)});
}
const tHtml=t=>`<div class="two"><div class="card gpt"><small>ChatGPT</small><div class="msg">${md(t.gpt)}</div></div><div class="card claude"><small>Claude</small><div class="msg">${md(t.claude)}</div></div></div><div class="card merged"><small>Объединённый ответ</small><div class="msg">${md(t.merged)}</div></div>`;
function showJudge(j){const w=(S.cur&&S.cur.wins)||{};const s=j.scores||{};const t=j.winner==='tie'?'Ничья':'Лучший ответ: '+(j.winner==='GPT'?'ChatGPT':'Claude');
  $('judgeLog').innerHTML=`<div class="verdict">${t}</div><div class="score"><span>ChatGPT<b>${s.GPT??'–'}</b></span><span>Claude<b>${s.Claude??'–'}</b></span></div><div class="msg">${md(j.reason||'')}</div><div class="msg wait">Счёт в этом чате: ChatGPT ${w.GPT||0} : ${w.Claude||0} Claude, ничьих ${w.tie||0}</div>`;
  $('wGpt').classList.toggle('best',j.winner==='GPT');$('wClaude').classList.toggle('best',j.winner==='Claude')}

/* вложения */
$('attach').onclick=()=>$('file').click();
$('web').onclick=()=>{S.search=!S.search;$('web').classList.toggle('on',S.search);$('web').setAttribute('aria-pressed',S.search)};
function drawFiles(){$('files').innerHTML=S.files.map(f=>`<span class="chip">${f.name.replace(/[<>&]/g,'')}</span>`).join('')}
$('file').onchange=async e=>{for(const f of e.target.files){
  if(f.size>3e6){alert('Файл «'+f.name+'» больше 3 МБ, такие на Vercel не проходят');continue}
  const isImg=f.type.startsWith('image/'),isPdf=f.type==='application/pdf';
  const data=await new Promise(res=>{const r=new FileReader();r.onload=()=>res(isImg||isPdf?r.result.split(',')[1]:r.result);isImg||isPdf?r.readAsDataURL(f):r.readAsText(f)});
  S.files.push({name:f.name,mt:f.type,kind:isImg?'image':isPdf?'pdf':'text',data})}
  e.target.value='';drawFiles()};

/* отправка */
$('q').addEventListener('keydown',e=>{if(e.key==='Enter'&&!e.shiftKey){e.preventDefault();$('send').click()}});
document.querySelectorAll('nav button').forEach(b=>b.onclick=()=>{S.tab=b.dataset.tab;
  document.querySelectorAll('nav button').forEach(x=>x.setAttribute('aria-selected',x===b));
  document.querySelectorAll('.view').forEach(v=>v.classList.toggle('on',v.id===S.tab))});
$('newChat').onclick=newChat;

$('send').onclick=async()=>{
  if(S.busy){S.ctl.abort();return}
  const q=$('q').value.trim();if(!q||!S.cur)return;
  const att=S.files;S.files=[];drawFiles();$('q').value='';
  S.busy=true;S.ctl=new AbortController();$('send').textContent='Стоп';
  const c=S.cur,sg=LS('sysG'),sc=LS('sysC');
  if(c.title==='Новый чат')c.title=q.slice(0,40);
  const um={role:'user',content:q,att};
  if(S.tab==='arena'){
    c.gpt.push(um);c.claude.push(um);addMsg($('gptLog'),'user',q,att);addMsg($('claudeLog'),'user',q,att);
    $('wGpt').classList.remove('best');$('wClaude').classList.remove('best');
    const [g,cl]=await Promise.all([run('gpt',c.gpt,sg,$('gptLog')),run('claude',c.claude,sc,$('claudeLog'))]);
    c.gpt.push({role:'assistant',content:g});c.claude.push({role:'assistant',content:cl});
    $('judgeLog').innerHTML='<p class="msg wait">Судья читает оба ответа…</p>';
    try{c.judge=await api('/api/judge','POST',{question:q,gpt:g,claude:cl});c.wins=c.wins||{};c.wins[c.judge.winner]=(c.wins[c.judge.winner]||0)+1;showJudge(c.judge)}catch(e){$('judgeLog').textContent='Судья не ответил'}
  }else{
    const th=$('thread');const e0=th.querySelector('.empty');if(e0)e0.remove();
    const u=document.createElement('div');u.className='msg user';u.style.cssText='margin-left:auto;width:fit-content';u.textContent=q;th.append(u);
    const box=document.createElement('div');box.innerHTML='<div class="two"><div class="card gpt"><small>ChatGPT</small><div class="msg wait">Думает…</div></div><div class="card claude"><small>Claude</small><div class="msg wait">Думает…</div></div></div><div class="card merged"><small>Объединённый ответ</small><div class="msg wait">Ждёт оба ответа…</div></div>';
    th.append(box);const [mg,mc,mm]=box.querySelectorAll('.msg');
    const hist=[...c.thist,um];
    const fill=(el,t)=>{el.classList.remove('wait');el.innerHTML=md(t);th.scrollTop=th.scrollHeight};
    let g='',cl='';
    await Promise.all([stream('gpt',hist,sg,t=>fill(mg,g=t)).catch(()=>{}),stream('claude',hist,sc,t=>fill(mc,cl=t)).catch(()=>{})]);
    const prompt=`Вопрос:\n${q}\n\nОтвет GPT:\n${g}\n\nОтвет Claude:\n${cl}\n\nОбъедини лучшее из двух ответов в один итоговый ответ. Исправь ошибки, убери повторы, отвечай на языке вопроса.`;
    let merged='';try{merged=await stream('claude',[{role:'user',content:prompt}],'',t=>fill(mm,merged=t))}catch(e){}
    c.tlog.push({q,att,gpt:g,claude:cl,merged});[mg,mc,mm].forEach(decorate);c.thist.push(um,{role:'assistant',content:merged});
  }
  await save();S.busy=false;$('send').textContent='Спросить';
};

/* кнопки под ответом: копировать и озвучить */
function decorate(el){
  if(el.nextElementSibling&&el.nextElementSibling.classList.contains('tools'))return;
  const t=document.createElement('div');t.className='tools';
  const mk=(label,fn)=>{const b=document.createElement('button');b.textContent=label;b.onclick=()=>fn(b);t.append(b)};
  mk('Копировать ответ',b=>{navigator.clipboard.writeText(el.innerText);b.textContent='Готово';setTimeout(()=>b.textContent='Копировать ответ',1200)});
  mk('Озвучить',()=>{if(speechSynthesis.speaking){speechSynthesis.cancel();return}
    const u=new SpeechSynthesisUtterance(el.innerText);u.lang=/[а-яё]/i.test(el.innerText)?'ru-RU':'en-US';speechSynthesis.speak(u)});
  el.after(t);
}
/* копирование кода и предпросмотр HTML */
document.addEventListener('click',e=>{const b=e.target.closest('.cp');if(!b)return;
  const code=b.closest('pre').querySelector('code').innerText;
  if(b.dataset.act==='view'){$('prevFrame').srcdoc=code;$('prev').showModal();return}
  navigator.clipboard.writeText(code);b.textContent='Готово';setTimeout(()=>b.textContent='Копировать',1200)});
$('prevX').onclick=()=>{$('prev').close();$('prevFrame').srcdoc=''};
/* поиск по чатам */
$('srch').oninput=loadList;
/* тема */
const setTheme=t=>{document.documentElement.dataset.theme=t;LS('theme',t)};setTheme(LS('theme')||'dark');
$('theme').onclick=()=>setTheme(document.documentElement.dataset.theme==='dark'?'light':'dark');
/* экспорт чата */
$('exp').onclick=()=>{const c=S.cur;if(!c)return;let t='# '+c.title+'\n\n';
  c.gpt.forEach((m,i)=>{if(m.role==='user')t+=`**Вы:** ${m.content}\n\n`;else t+=`**ChatGPT:** ${m.content}\n\n**Claude:** ${(c.claude[i]||{}).content||''}\n\n`});
  c.tlog.forEach(x=>{t+=`**Вы (вместе):** ${x.q}\n\n**GPT:** ${x.gpt}\n\n**Claude:** ${x.claude}\n\n**Объединённый ответ:** ${x.merged}\n\n`});
  const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([t],{type:'text/markdown'}));a.download=(c.title||'chat')+'.md';a.click()};
/* аккаунт */
async function me(){const r=await api('/api/me');const acc=$('acc');acc.innerHTML='';
  if(r.name){const n=document.createElement('span');n.textContent=r.name;const b=document.createElement('button');b.className='small';b.textContent='Выйти';
    b.onclick=async()=>{await api('/api/logout','POST');location.reload()};acc.append(n,b)}
  else{const b=document.createElement('button');b.className='small';b.textContent='Войти или создать аккаунт';b.onclick=()=>$('auth').showModal();acc.append(b)}}
async function authGo(kind){const r=await fetch('/api/'+kind,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:$('an').value,password:$('ap').value})});
  const t=await r.text();let j;try{j=JSON.parse(t)}catch(e){j={error:t}}
  if(!r.ok){$('ae').textContent=j.error||'Ошибка';return}
  if(kind==='register'){await authGo('login');return}location.reload()}
$('authX').onclick=()=>$('auth').close();$('doLogin').onclick=()=>authGo('login');$('doReg').onclick=()=>authGo('register');
/* память */
async function loadMem(){const l=await api('/api/memory');$('mem').innerHTML='';
  l.forEach(m=>{const d=document.createElement('div');const s=document.createElement('span');s.textContent=m.text;const b=document.createElement('button');b.textContent='✕';
    b.onclick=async()=>{await api('/api/memory/'+m.id,'DELETE');loadMem()};d.append(s,b);$('mem').append(d)})}
$('memAdd').onclick=async()=>{const t=$('memIn').value.trim();if(!t)return;$('memIn').value='';await api('/api/memory','POST',{text:t});loadMem()};
/* картинки */
$('img').onclick=async()=>{const p=$('q').value.trim();if(!p||!S.cur)return;$('q').value='';
  const log=S.tab==='arena'?$('gptLog'):$('thread');addMsg(log,'user','Картинка: '+p);
  const w=addMsg(log,'assistant','');w.textContent='Рисует…';
  try{const r=await fetch('/api/image',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({prompt:p})});
    const t=await r.text();let j;try{j=JSON.parse(t)}catch(e){j={error:t}}
    if(j.error){w.textContent=j.error;return}
    w.textContent='';const im=new Image();im.src=j.url;im.style.cssText='max-width:100%;border-radius:10px';
    const a=document.createElement('a');a.href=j.url;a.download='image.png';a.textContent='Скачать';w.append(im,document.createElement('br'),a)
  }catch(e){w.textContent='Ошибка: '+e.message}};
/* голосовой ввод */
const SR=window.SpeechRecognition||window.webkitSpeechRecognition;
if(!SR)$('mic').style.display='none';else{let rec=null;
  $('mic').onclick=()=>{if(rec){rec.stop();return}rec=new SR();rec.lang='ru-RU';rec.interimResults=true;const base=$('q').value;
    rec.onresult=e=>{$('q').value=(base+' '+[...e.results].map(r=>r[0].transcript).join('')).trim()};
    rec.onend=()=>{rec=null;$('mic').classList.remove('on','mic')};rec.start();$('mic').classList.add('on','mic')}}

async function boot(){await loadList();if(S.chats.length)await openChat(S.chats[0].id);else await newChat()}
me();loadMem();boot();
</script>
</body>
</html>
'''




@app.get("/")
def index():
    return render_template_string(PAGE, gm=OPENAI_MODEL, cm=CLAUDE_MODEL)
