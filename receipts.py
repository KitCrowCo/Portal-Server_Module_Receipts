# modules/receipts/receipts.py
"""
Receipts - take a picture now, sort it out later.
Stages a receipt goes through, each shown as its own place in the list: Waiting (kept until someone says read, when reading is set to wait), Queued, Reading, To check (read and filled in, waiting for a person), Filed (checked, in a folder), Problems (reading failed after its tries; the reason shown), Bin (deleted, recoverable until emptied).
Capture is one tap (camera or gallery, an optional note, more pages added to the same receipt). Reading runs in the background through Aviary pipelines shipped in library/pipeline (receipt_read: a model that can see; receipt_fill: a text model over text recognition) or text recognition alone, so nothing waits on it.
What reading proposes is kept beside what a person typed: a field a person has changed is never filled in again by a later reading. Filing, moving and deleting are always a person's choice.
Receipts belong to a book (a set of receipts shared by its members, like Finance's groups); data under data/receipts/books/<book>/ (receipts.db, pictures/<receipt>/<n>.jpg, settings.json). Nothing leaves the portal except to the machines Aviary places the reading on.
"""
import io, re, csv, json, time, uuid, base64, shutil, sqlite3, asyncio, subprocess
from functools import lru_cache
from pathlib import Path
from contextlib import contextmanager
from datetime import date, datetime
from sqlalchemy import text as sql_text
from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, FileResponse, Response

MODULE_META = {"label": "Receipts", "icon": "&#x1F9FE;", "description": "Take a picture of a receipt now; it is read in the background and waits for you to check it"}
router = APIRouter(redirect_slashes=False)
_P = "/module/receipts"
ENV, BOOKS_DIR = {}, None
UI = BI = IM = TM = AV = PROV = None
WAKE, TASKS = None, set()   # WAKE: set when there is something new to read; TASKS: background work kept referenced (the event loop holds tasks weakly)

def _esc(s) -> str: return str("" if s is None else s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")
def _user(request) -> str: return request.state.user.username
def _money(v, cur: str = "") -> str: return "" if v is None else f"""{v:,.2f}{" " + cur if cur else ""}"""

# --- Books (who shares a set of receipts) ---

def _books() -> dict: return json.loads((BOOKS_DIR / "books.json").read_text()) if (BOOKS_DIR / "books.json").exists() else {}
def _save_books(b: dict): BI.write_json_atomic(BOOKS_DIR / "books.json", b)
def _my_books(user: str) -> dict: return {k: v for k, v in _books().items() if user in v.get("members", [])}
def _member(user: str, bid: str) -> bool: return user in _books().get(bid, {}).get("members", [])
def _folders(bid: str) -> list: return _books()[bid].get("folders") or ["Filed"]

def _real_users() -> list:
    with contextmanager(ENV["db"])() as db: return sorted(r[0] for r in db.execute(sql_text("SELECT username FROM users")))

def _new_book(user: str, name: str) -> str:
    """A book of this login's, with the usual folders; its folder and store are made now."""
    b, bid = _books(), uuid.uuid4().hex[:10]
    b[bid] = {"name": name, "members": [user], "folders": ["Filed", "Groceries", "Household", "Tax", "Returns"], "made_by": user, "made": time.time()}
    (BOOKS_DIR / bid / "pictures").mkdir(parents=True, exist_ok=True)
    _save_books(b)
    _make_store(bid)
    return bid

async def _book(request) -> str:
    """The book this login has open: the one chosen last, else the first it is in, else a new one of its own."""
    user, mine = _user(request), _my_books(_user(request))
    bid = await ENV["get_state"](request, scope="user", namespace="receipts", key="book")
    if bid in mine: return bid
    return next(iter(mine), None) or _new_book(user, f"{user}'s receipts")

# --- Store ---

FIELDS = [("merchant", "Shop", "text"), ("rdate", "Date", "date"), ("total", "Total", "number"), ("subtotal", "Subtotal", "number"), ("tax", "Tax", "number"), ("tip", "Tip", "number"), ("currency", "Currency", "text"), ("payment", "Paid with", "text"), ("category", "Category", "category"), ("note", "Note", "long")]   # what a person checks and edits; the reading's answer fills the same names
NUMBERS = {n for n, _, k in FIELDS if k == "number"}
STAGES = [("waiting", "Waiting", "kept until you press Read waiting"), ("queued", "Queued", "to be read in the background"), ("reading", "Reading", "being read now"), ("check", "To check", "read and filled in: check and file them"), ("problem", "Problems", "reading failed after its tries: the reason is on each"), ("bin", "Bin", "deleted: put back, or empty the bin for good")]

SCHEMA = """CREATE TABLE IF NOT EXISTS receipts (id TEXT PRIMARY KEY, made REAL, by TEXT, status TEXT, folder TEXT, pages INTEGER DEFAULT 0, note TEXT DEFAULT '', merchant TEXT DEFAULT '', rdate TEXT DEFAULT '', total REAL, subtotal REAL, tax REAL, tip REAL, currency TEXT DEFAULT '', payment TEXT DEFAULT '', category TEXT DEFAULT '', items TEXT DEFAULT '[]',
                text TEXT DEFAULT '', answer TEXT DEFAULT '', proposed TEXT DEFAULT '{}', edited TEXT DEFAULT '[]', unsure TEXT DEFAULT '', error TEXT DEFAULT '', tries INTEGER DEFAULT 0, next_try REAL DEFAULT 0, read_with TEXT DEFAULT '', read_at REAL, checked_by TEXT DEFAULT '', checked_at REAL, finance TEXT DEFAULT '', was TEXT DEFAULT '')"""

@contextmanager
def _db(bid: str):
    """The book's store, committed and closed when the block ends (the table itself is made with the book, and checked at start)."""
    c = sqlite3.connect(BOOKS_DIR / bid / "receipts.db")
    c.row_factory = sqlite3.Row
    try:
        with c: yield c
    finally: c.close()

def _make_store(bid: str):
    """The table, and any column a later version added (each added empty, nothing else touched)."""
    with _db(bid) as c:
        c.execute(SCHEMA)
        have = {r[1] for r in c.execute("PRAGMA table_info(receipts)")}
        for name, rest in re.findall(r"(\w+) ((?:TEXT|REAL|INTEGER)(?: DEFAULT (?:'[^']*'|\d+))?)", SCHEMA.split("(", 1)[1]):
            if name not in have: c.execute(f"ALTER TABLE receipts ADD COLUMN {name} {rest}")

def _row(r) -> dict: return {**dict(r), "items": json.loads(r["items"] or "[]"), "proposed": json.loads(r["proposed"] or "{}"), "edited": json.loads(r["edited"] or "[]")} if r else None
def _get(bid: str, rid: str) -> dict:
    with _db(bid) as c: return _row(c.execute("SELECT * FROM receipts WHERE id=?", (rid,)).fetchone())

def _set(bid: str, rid: str, **kw):
    kw = {k: json.dumps(v, ensure_ascii=False) if k in ("items", "proposed", "edited") else v for k, v in kw.items()}
    with _db(bid) as c: c.execute(f"""UPDATE receipts SET {", ".join(f"{k}=?" for k in kw)} WHERE id=?""", (*kw.values(), rid))

def _list(bid: str, view: str, q: str = "") -> list:
    """The receipts of one place: a stage (waiting, queued, reading, check, problem, bin), a folder (folder:<name>), or all (every one not in the bin), newest first; q filters by shop, note, category or read text."""
    where, args = ("status=?", [view]) if view in dict((s[0], 1) for s in STAGES) else ("status='done' AND folder=?", [view[7:]]) if view.startswith("folder:") else ("status!='bin'", [])
    if q: where, args = f"{where} AND (merchant LIKE ? OR note LIKE ? OR category LIKE ? OR text LIKE ?)", [*args, *[f"%{q}%"] * 4]
    with _db(bid) as c: return [_row(r) for r in c.execute(f"SELECT * FROM receipts WHERE {where} ORDER BY made DESC", args)]

def _counts(bid: str) -> dict:
    with _db(bid) as c: n = {**{r[0]: r[1] for r in c.execute("SELECT status, COUNT(*) FROM receipts GROUP BY status")}, **{f"folder:{r[0]}": r[1] for r in c.execute("SELECT folder, COUNT(*) FROM receipts WHERE status='done' GROUP BY folder")}}
    return {**n, "all": sum(v for k, v in n.items() if ":" not in k and k != "bin")}

# --- Settings (per book) ---

READ_WITH = [("vision", "A model that can see (reads the pictures and fills in, in one go)"), ("ocr_ai", "Text recognition on this server, then a text model fills in"), ("ocr", "Text recognition only (simple guesses for shop, date and total; you fill in the rest)")]
READ_SHORT = {"vision": "a model that can see", "ocr_ai": "text recognition, then a text model", "ocr": "text recognition"}
CATEGORIES = "Groceries, Dining, Fuel, Household, Health, Kids, Pets, Clothing, Entertainment, Travel, Utilities, Gifts, Events, Work, Other"

def _fields(eyes: list = (), writers: list = ()) -> list:
    F = BI.SettingField
    return [F("read_with", "Read with", "select", "vision", options=READ_WITH, hint="How a new receipt is read. A model that can see needs nothing on the portal's machine; text recognition needs the tesseract program there (the note below says whether it is, and the exact line to add it)."),
            F("when", "When to read", "select", "now", options=[("now", "As soon as a picture comes in"), ("wait", "Only when I press Read waiting")], hint="Waiting receipts stay in Waiting until someone in the book presses Read waiting."),
            F("eyes", "Model that reads pictures", "select", "", options=[("", "any model that can see, wherever one is free"), *eyes], hint="For Read with = a model that can see. Pinned: only this one is used; the reading waits for it."),
            F("writer", "Model that fills in from text", "select", "", options=[("", "any text model, wherever one is free"), *writers], hint="For Read with = text recognition, then a text model."),
            F("categories", "Categories", "text", CATEGORIES, hint="Separated by commas; the reading picks one, and the check form offers them."),
            F("currency", "Currency when none is printed", "text", "USD"),
            F("instructions", "Further instructions for the reading", "textarea", "", hint="Added to what the model is asked: the languages your receipts are in, a shop that prints its name oddly, what goes in which category."),
            F("folder_by_category", "Offer the folder named like the category when filing", "checkbox", True, hint="On the check form the folder of that name is chosen for you (only chosen - filing is still your press)."),
            F("think", "Thinking", "checkbox", False, advanced=True, hint="Lets the model think before answering: slower, sometimes better on hard-to-read receipts."),
            F("side", "Longest side of the picture sent for reading", "number", 1600, advanced=True, hint="In pixels. The picture kept is the one you took, whatever this is; larger reads small print better and takes longer."),
            F("langs", "Text recognition languages", "checklist", ["eng"], options=[(c, f"{LANG_NAMES.get(c, c)} ({c})") for c in _langs()], advanced=True, hint="For text recognition only: the languages tesseract has on this machine; tick those your receipts are in. Another language is one more package in the portal's Dockerfile (the note below has the line)."),
            F("psm", "Text recognition page layout", "select", 6, options=[(6, "one block of text (receipts, most often best)"), (4, "a single column of text of varying sizes"), (11, "scattered text, as much as can be found"), (3, "automatic")], advanced=True, hint="Tesseract's page segmentation mode (--psm)."),
            F("tries", "Tries before a receipt goes to Problems", "number", 3, advanced=True),
            F("retry_min", "Minutes between tries", "number", 10.0, advanced=True, hint="A reading that failed (no model free, a machine down) is tried again after this long."),
            F("at_once", "Receipts read at once", "number", 1, advanced=True),
            F("keep_runs", "Keep the reading runs", "checkbox", False, advanced=True, hint="On: each reading stays in Aviary's runs (with its pictures) for looking at how it went. Off: removed once its answer is kept here.")]

def _group(bid: str, eyes: list = (), writers: list = ()): return BI.SettingsGroup("receipts", "Receipts", _fields(eyes, writers), BOOKS_DIR / bid / "settings.json")
def _settings(bid: str) -> dict: return _group(bid).load()
def _cats(s: dict) -> list: return BI.as_name_list(s["categories"])

async def _assets(cap: str, missed: list = None) -> list:
    """(provider|asset, label) for every model a provider offers for a capability, asked of all providers at once. A provider that does not answer within 15 s is left out; why goes into missed, when given."""
    async def one(p):
        try: return [(f"""{p["id"]}|{a["name"]}""", f"""{a["name"]} on {p.get("name") or p["id"]}""") for a in await asyncio.wait_for(PROV.assets(p, cap), 15)]
        except (PROV.ProviderError, asyncio.TimeoutError, OSError) as e:
            if missed is not None: missed.append(f"""{p.get("name") or p["id"]}: {type(e).__name__ if isinstance(e, asyncio.TimeoutError) else e}""")
            return []
    return sorted({o for os_ in await asyncio.gather(*(one(p) for p in AV.lib.list("provider"))) for o in os_}, key=lambda o: o[1].lower())

def _pin(value: str) -> dict: return dict(zip(("provider", "asset"), value.split("|", 1))) if value and "|" in value else None

# --- Pictures ---

def _pics(bid: str, rid: str) -> Path: return BOOKS_DIR / bid / "pictures" / rid
def _pages(bid: str, rid: str) -> list: return sorted((p for p in _pics(bid, rid).glob("[0-9]*.*") if p.stem.isdigit()), key=lambda p: int(p.stem))   # n.jpg as taken; n_thumb.jpg beside it is its small copy

async def _keep_picture(bid: str, rid: str, upload) -> int:
    """The picture as it was taken, as the receipt's next page; answers the page number. A picture this server cannot open (HEIC without a reader) is kept too, and its reading says why it failed."""
    n = len(_pages(bid, rid)) + 1
    ext = (Path(upload.filename or "").suffix or ".jpg").lower()
    _pics(bid, rid).mkdir(parents=True, exist_ok=True)
    (_pics(bid, rid) / f"{n}{ext}").write_bytes(await upload.read())
    return n

def _opened(path: Path):
    from PIL import Image, ImageOps
    try: return ImageOps.exif_transpose(Image.open(path)).convert("RGB")
    except (OSError, ValueError) as e: raise ValueError(f"""{path.name} cannot be opened as a picture here ({e}). A phone saving HEIC: set its camera to "Most compatible" (JPEG).""")

def _jpeg(path: Path, side: int, quality: int = 85) -> bytes:
    im = _opened(path)
    im.thumbnail((side, side))
    out = io.BytesIO()
    im.save(out, "JPEG", quality=quality)
    return out.getvalue()

def _thumb(path: Path) -> Path:
    """A small copy beside the page (n_thumb.jpg), made once."""
    t = path.with_name(f"{path.stem}_thumb.jpg")
    if not t.exists(): t.write_bytes(_jpeg(path, 320, 75))
    return t

# --- Reading (the background stages) ---

def tesseract_found() -> str: return shutil.which("tesseract") or ""

LANG_NAMES = {"eng": "English", "spa": "Spanish", "fra": "French", "deu": "German", "ita": "Italian", "por": "Portuguese", "nld": "Dutch", "chi_sim": "Chinese, simplified", "chi_tra": "Chinese, traditional", "jpn": "Japanese", "kor": "Korean", "vie": "Vietnamese", "tgl": "Tagalog", "rus": "Russian", "ukr": "Ukrainian", "pol": "Polish", "ara": "Arabic", "hin": "Hindi", "heb": "Hebrew", "tha": "Thai", "ind": "Indonesian"}

@lru_cache(maxsize=1)
def _langs() -> tuple:
    """The languages tesseract has on this machine (tesseract --list-langs, without osd and equ, which are not languages); () without tesseract. Read once: they change only when the portal's image is rebuilt."""
    if not tesseract_found(): return ()
    return tuple(l.strip() for l in subprocess.run(["tesseract", "--list-langs"], capture_output=True, text=True, timeout=20).stdout.splitlines()[1:] if l.strip() and l.strip() not in ("osd", "equ"))

def _pack(code: str) -> str: return "tesseract-ocr-" + code.replace("_", "-").lower()   # Debian's package of a tesseract language (chi_sim -> tesseract-ocr-chi-sim)

def _apt_line() -> str:
    """The portal's own Dockerfile apt-get install line with tesseract-ocr added, when the Dockerfile is beside the core (its repository) and has one; else empty."""
    f = Path(BI.__file__).resolve().parent / "Dockerfile"
    line = next((l for l in f.read_text().splitlines() if "apt-get install" in l), "") if f.exists() else ""
    return re.sub(r"(apt-get install[^&]*?)(\s*&&|$)", r"\1 tesseract-ocr\2", line, count=1) if line else ""

def _ocr_note(read_with: str) -> str:
    """What text recognition needs, shown in Settings only when Read with uses it: where tesseract is and its languages, or the exact change that adds it."""
    if read_with == "vision": return ""
    if (found := tesseract_found()): return f"""<div class="dim tiny">Text recognition: tesseract at <span class="mono">{_esc(found)}</span>, with {_esc(", ".join(f"{LANG_NAMES.get(c, c)} ({c})" for c in _langs()) or "no languages")}. Another language: add its package to the portal's Dockerfile apt-get line (Spanish <span class="mono">tesseract-ocr-spa</span>, Simplified Chinese <span class="mono">tesseract-ocr-chi-sim</span>: tesseract-ocr- and the code with - for _), then rebuild.</div>"""
    line = _apt_line()
    shown = f"""<div class="quote-block mono tiny pre-wrap">{_esc(line)}</div>""" if line else """<div class="dim tiny">(the portal's Dockerfile was not found beside its core: add <span class="mono">tesseract-ocr</span> to the apt-get install line of the image it is built from)</div>"""
    return f"""<div class="err-box tiny">Text recognition needs the tesseract program, and it is not in the portal's image. In the portal's Dockerfile, the apt-get line becomes:</div>{shown}<div class="dim tiny">Then <span class="mono">docker compose up -d --build</span>. <span class="mono">tesseract-ocr</span> brings English with it (tesseract-ocr-eng); each other language is one more package on that line, e.g. <span class="mono">tesseract-ocr-spa</span> for Spanish. Free software, works offline. Or set Read with = a model that can see, which needs none of this.</div>"""

def _eyes_note(n: int) -> str:
    """For Read with = a model that can see: how many the machines offer now, and what to do when none."""
    return f"""<div class="dim tiny">Read with a model that can see: nothing to install on the portal's machine; {n} offered by the machines now.</div>""" if n else """<div class="err-box tiny">No model that can see is offered by the portal's machines now: receipts wait in Queued and go to Problems after their tries. Settings &gt; Models &gt; the model &gt; <i>can do</i> says why a model does not see pictures (Look for its projector fetches the missing part).</div>"""

async def _ocr(paths: list, lang: str, psm: int = 6) -> str:
    """Text recognition of each page with tesseract on this machine, pages joined in order."""
    if not tesseract_found(): raise ValueError("text recognition needs the tesseract program on the portal's machine, and it is not there: Receipts > Settings shows the exact Dockerfile line, or set Read with = a model that can see")
    if (gone := [c for c in lang.split("+") if c not in _langs()]): raise ValueError(f"""tesseract here has no {", ".join(gone)} (it has {", ".join(_langs()) or "none"}): add {", ".join(_pack(c) for c in gone)} to the portal's Dockerfile, or untick it in Settings""")
    out = []
    for n, p in enumerate(paths, 1):
        proc = await asyncio.create_subprocess_exec("tesseract", "stdin", "stdout", "-l", lang, "--psm", str(psm), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        said, err = await proc.communicate(_jpeg(p, 3000, 92))
        if proc.returncode: raise ValueError(f"""tesseract failed on page {n}: {err.decode(errors="replace").strip()}""")
        out.append(said.decode(errors="replace").strip())
    return "\n\n".join(out)

_AMOUNT = re.compile(r"(?<![\d.])(\d{1,6}(?:[.,]\d{3})*[.,]\d{2})(?!\d)")
_DATES = [(re.compile(r"\b(20\d\d)[-/.](\d{1,2})[-/.](\d{1,2})\b"), (1, 2, 3)), (re.compile(r"\b(\d{1,2})[-/.](\d{1,2})[-/.](20\d\d|\d\d)\b"), (3, 1, 2))]

def _num(s: str) -> float: return float(s.replace(",", "")) if re.search(r"\.\d{2}$", s) else float(s.replace(".", "").replace(",", "."))

def _guess(text: str) -> dict:
    """Shop, date and total from read text without a model: the first line with letters, the first date (month first for d/m/y forms), the amount on the last line naming a total (never a subtotal), else the largest amount."""
    lines = [l.strip() for l in text.splitlines() if l.strip()]
    found = {"merchant": next((l for l in lines if re.search(r"[A-Za-z]{3}", l)), "")}
    for rx, (y, m, d) in _DATES:
        if (g := rx.search(text)):
            yy = int(g[y]) + (2000 if int(g[y]) < 100 else 0)
            try: found["date"] = date(yy, int(g[m]), int(g[d])).isoformat(); break
            except ValueError: continue
    totals = [a for l in lines if re.search(r"total|amount due|balance due|to pay", l, re.I) and not re.search(r"sub\s*-?\s*total", l, re.I) for a in _AMOUNT.findall(l)]
    every = [_num(a) for a in _AMOUNT.findall(text)]
    found["total"] = _num(totals[-1]) if totals else max(every) if every else None
    return found

def _answer_json(answer: str) -> dict:
    """The JSON object in a model's answer (inside a ``` block or bare); ValueError with the start of the answer when there is none."""
    s = re.sub(r"<think>.*?</think>", "", answer or "", flags=re.S)
    s = (re.search(r"```(?:json)?\s*(\{.*?\})\s*```", s, re.S) or re.search(r"(\{.*\})", s, re.S) or [None, None])[1]
    if not s: raise ValueError(f"""the answer holds no JSON object: {(answer or "(empty)")[:400]}""")
    try: return json.loads(s)
    except json.JSONDecodeError: return json.loads(re.sub(r",\s*([}\]])", r"\1", s))   # a trailing comma is the usual slip

def _clean(found: dict, s: dict) -> dict:
    """The answer's values in the store's names and types: numbers as numbers, the date as YYYY-MM-DD when it reads as one, the category one of the book's (else kept as said)."""
    out = {"merchant": str(found.get("merchant") or "").strip(), "rdate": str(found.get("date") or "").strip()[:10], "currency": str(found.get("currency") or "").strip().upper()[:3] or s["currency"], "payment": str(found.get("payment") or "").strip(), "unsure": str(found.get("unsure") or "").strip()}
    for k in NUMBERS:
        v = found.get(k)
        try: out[k] = None if v in (None, "") else round(float(str(v).replace(",", "").replace("$", "")), 2)
        except ValueError: out[k] = None
    cat = str(found.get("category") or "").strip()
    out["category"] = next((c for c in _cats(s) if c.lower() == cat.lower()), cat)
    out["items"] = [{"name": str(i.get("name") or ""), "qty": i.get("qty"), "price": i.get("price")} for i in found.get("items") or [] if isinstance(i, dict)]
    return out

async def _run(pid: str, inputs: dict, owner: str, pins: dict, keep: bool) -> str:
    """One reading through Aviary: started as the receipt's owner, waited on, its answer given back; the run is removed afterwards unless keep."""
    rid = await AV.start(pid, inputs, owner=owner, pins=pins or None, case={"private": True})
    state, run = await AV.director.wait(rid), AV.director.runs[rid]
    if state != "done": raise ValueError(f"""the reading run ({pid}) is {state}: {run.meta.get("error") or "no reason given"}""")
    answer = run.data.get("answer") or ""
    if not keep: AV.director.remove(rid)
    return answer

async def _read(bid: str, r: dict):
    """One receipt read by the book's settings; what it proposes fills every field no person has changed."""
    s, paths = _settings(bid), _pages(bid, r["id"])
    if not paths: raise ValueError("it has no pictures")
    asked = {"note": r["note"], "categories": ", ".join(_cats(s)), "currency": s["currency"], "instructions": s["instructions"], "think": bool(s["think"])}
    if s["read_with"] == "vision":
        answer = await _run("receipt_read", {**asked, "images": [base64.b64encode(_jpeg(p, int(s["side"]))).decode() for p in paths]}, r["by"], {"eyes": _pin(s["eyes"])} if _pin(s["eyes"]) else None, s["keep_runs"])
        found = _answer_json(answer)
        read = str(found.get("text") or "")
    else:
        read = await _ocr(paths, "+".join(BI.as_name_list(s["langs"])) or "eng", int(s["psm"]))
        if s["read_with"] == "ocr_ai":
            answer = await _run("receipt_fill", {**asked, "text": read}, r["by"], {"writer": _pin(s["writer"])} if _pin(s["writer"]) else None, s["keep_runs"])
            found = _answer_json(answer)
        else: answer, found = "", _guess(read)
    got = _clean(found, s)
    _set(bid, r["id"], status="check", text=read, answer=answer, proposed=got, unsure=got["unsure"], error="", read_with=s["read_with"], read_at=time.time(), **{k: v for k, v in got.items() if k not in r["edited"] and k != "unsure"})

async def _read_one(bid: str, rid: str):
    r, s = _get(bid, rid), _settings(bid)
    _set(bid, rid, status="reading", tries=r["tries"] + 1)
    await _changed(bid)
    try: await _read(bid, r)
    except (ValueError, KeyError, PROV.ProviderError, OSError, json.JSONDecodeError) as e:
        last = r["tries"] + 1 >= int(s["tries"])
        _set(bid, rid, status="problem" if last else "queued", error=f"""read with {READ_SHORT.get(s["read_with"], s["read_with"])}: {type(e).__name__}: {e}""", next_try=time.time() + float(s["retry_min"]) * 60)
        print(f"""[receipts] {bid}/{rid} reading failed (try {r["tries"] + 1}): {e}""", flush=True)
    await _changed(bid)

async def _worker():
    """Reads queued receipts of every book, a few at a time; woken by a new picture or Read waiting, else when the next retry is due (at least once a minute)."""
    for bid in _books():
        with _db(bid) as c: c.execute("UPDATE receipts SET status='queued' WHERE status='reading'")   # cut off by a stop: read again
    while True:
        WAKE.clear()
        for bid in _books():
            n = max(1, int(_settings(bid)["at_once"]))
            with _db(bid) as c: due = [x[0] for x in c.execute("SELECT id FROM receipts WHERE status='queued' AND next_try<=? ORDER BY made LIMIT ?", (time.time(), n))]
            if due: await asyncio.gather(*(_read_one(bid, rid) for rid in due))
        try: await asyncio.wait_for(WAKE.wait(), max(0.5, min(60.0, _next_due() - time.time())))
        except asyncio.TimeoutError: pass

def _next_due() -> float:
    """When the soonest queued receipt of any book is due (now or in the past: go straight on); without any, an hour from now."""
    due = [time.time() + 3600]
    for bid in _books():
        with _db(bid) as c: due.append(c.execute("SELECT MIN(next_try) FROM receipts WHERE status='queued'").fetchone()[0] or due[0])
    return min(due)

async def _changed(bid: str):
    """Tells every member's open Receipts page that this book changed: the stage counts and the list redraw themselves (rc-changed)."""
    for m in _books().get(bid, {}).get("members", []): await ENV["push_to_client"](m, {"t": "trigger", "event": "rc-changed", "detail": {"book": bid}})

# --- Views ---

def _vals(verb: str, **kw) -> str: return f"""hx-post="/im/in" hx-swap="none" hx-vals='{_esc(json.dumps({"type": f"receipts_{verb}", "lvl": 1, **kw}))}'"""
def _btn(label: str, verb: str, cls: str = "ui-btn", confirm: str = "", **kw) -> str: return f"""<button type="button" class="{cls}" {_vals(verb, **kw)}{f' hx-confirm="{_esc(confirm)}"' if confirm else ""}>{label}</button>"""

def _capture_html(bid: str, to: str = "", said: str = "") -> str:
    """The one-tap capture: camera or gallery, an optional note; with to, the pictures are more pages of that receipt."""
    s, r = _settings(bid), _get(bid, to) if to else None
    head = f"""<div class="info-bar">Adding pages to the receipt taken {datetime.fromtimestamp(r["made"]).strftime("%b %d %H:%M")} ({r["pages"]} so far) {_btn("Done - start a new one", "capture_new", "chip")}</div>""" if r else ""
    when = "read as soon as it is in" if s["when"] == "now" else "kept in Waiting until you press Read waiting"
    pick = lambda label, cap, multi: f"""<label class="ui-btn rc-big">{label}<input type="file" name="pic" accept="image/*"{' capture="environment"' if cap else ""}{" multiple" if multi else ""} hidden onchange="this.form.requestSubmit()"></label>"""
    return f"""<form id="rc-capture" class="rc-capture" hx-post="/im/in" hx-encoding="multipart/form-data" hx-swap="none" hx-indicator="#rc-sending">
                   <input type="hidden" name="type" value="receipts_capture"><input type="hidden" name="lvl" value="1"><input type="hidden" name="to" value="{_esc(to)}">
                   {head}
                   <div class="row rc-pick">{pick("&#x1F4F7; Take a picture", True, False)}{pick("&#x1F5BC; Choose pictures", False, True)}</div>
                   <input type="text" name="note" class="module-select" style="width:100%" placeholder="Note (optional): what it was for, who paid, return by ..." value="">
                   <div class="dim tiny">Each picture is kept as you took it and {when}. Several pictures chosen at once are pages of one receipt. <b id="rc-sending" class="htmx-indicator">Sending&#x2026;</b></div>
                   <div id="rc-said">{said}</div><div id="rc-offline" class="info-bar" style="display:none"></div>
               </form>{OFFLINE_JS}"""

# The capture keeps pictures on the phone when the portal cannot be reached (no signal, the portal restarting): stored in the browser (IndexedDB), sent by themselves when the connection is back (the browser says it is online, and every 30 s), then removed from the phone. Only this page's own failed captures are kept; nothing else is stored.
OFFLINE_JS = """<script>
window.rcQ = window.rcQ || (function () {
  var DB = 'receipts-offline', ST = 'captures', busy = false;
  function open() { return new Promise(function (ok, no) { var r = indexedDB.open(DB, 1); r.onupgradeneeded = function () { r.result.createObjectStore(ST, {autoIncrement: true}); }; r.onsuccess = function () { ok(r.result); }; r.onerror = function () { no(r.error); }; }); }
  function each() { return open().then(function (d) { return new Promise(function (ok) { var out = [], c = d.transaction(ST).objectStore(ST).openCursor(); c.onsuccess = function () { var x = c.result; if (x) { out.push({key: x.key, v: x.value}); x.continue(); } else ok(out); }; }); }); }
  function drop(key) { return open().then(function (d) { return new Promise(function (ok) { var t = d.transaction(ST, 'readwrite'); t.objectStore(ST).delete(key); t.oncomplete = ok; }); }); }
  function show() { each().then(function (all) { var el = document.getElementById('rc-offline'); if (!el) return; el.style.display = all.length ? '' : 'none'; el.textContent = all.length + ' receipt' + (all.length === 1 ? '' : 's') + ' kept on this phone, sent by themselves once the portal answers again.'; }); }
  function keep(form) {
    var fd = new FormData(form), files = fd.getAll('pic').filter(function (f) { return f && f.size; });
    if (!files.length) return;
    open().then(function (d) { var t = d.transaction(ST, 'readwrite'); t.objectStore(ST).add({note: fd.get('note') || '', to: fd.get('to') || '', files: files, t: Date.now()}); t.oncomplete = function () { form.reset(); show(); }; });
  }
  function send() {
    if (busy || !navigator.onLine) return; busy = true;
    each().then(function (all) {
      return all.reduce(function (p, e) { return p.then(function () {
        var fd = new FormData(); fd.append('type', 'receipts_capture'); fd.append('lvl', '1'); fd.append('note', e.v.note); fd.append('to', e.v.to);
        e.v.files.forEach(function (f) { fd.append('pic', f, f.name || 'picture.jpg'); });
        return fetch('/im/in', {method: 'POST', body: fd, credentials: 'same-origin'}).then(function (r) { if (r.ok) return drop(e.key); });
      }); }, Promise.resolve());
    }).catch(function () {}).then(function () { busy = false; show(); });
  }
  document.body.addEventListener('htmx:sendError', function (ev) { if (ev.detail.elt && ev.detail.elt.id === 'rc-capture') keep(ev.detail.elt); });
  document.body.addEventListener('htmx:responseError', function (ev) { if (ev.detail.elt && ev.detail.elt.id === 'rc-capture' && ev.detail.xhr.status >= 500) keep(ev.detail.elt); });
  window.addEventListener('online', send); setInterval(send, 30000);
  return {keep: keep, send: send, show: show};
})();
rcQ.show(); rcQ.send();
</script>"""

def _saved_html(bid: str, rid: str) -> str:
    r = _get(bid, rid)
    return f"""<div class="glass rc-saved">&#x2705; Kept: {r["pages"]} page{"s" if r["pages"] != 1 else ""}{(" - " + _esc(r["note"])) if r["note"] else ""}. <span class="row">{_btn("&#x2795; Add a page to this one", "capture_more", "chip", rid=rid)} {_btn("Open it", "open", "chip", rid=rid)}</span></div>"""

def _stages_html(bid: str, view: str) -> str:
    """Every place a receipt can be, with how many are there: the stages first, then the book's folders."""
    n = _counts(bid)
    chip = lambda key, label, hint: f"""<button type="button" class="chip{" rc-on" if key == view else ""}" title="{_esc(hint)}" {_vals("view", view=key)}>{label} <b>{n.get(key, 0)}</b></button>"""
    stages = "".join(chip(k, l, h) for k, l, h in STAGES if n.get(k) or k in ("check", view) or k == "waiting" and _settings(bid)["when"] == "wait")
    folders = "".join(chip(f"folder:{f}", f"&#x1F4C1; {_esc(f)}", f"filed in {f}") for f in _folders(bid))
    return f"""<div id="rc-stages" class="row rc-stages">{chip("all", "All", "every receipt not in the bin")}{stages}<span class="rc-sep"></span>{folders}</div>"""

def _line(bid: str, r: dict) -> str:
    """One receipt in a list: its first page small, shop, date, total, where it stands."""
    first = _pages(bid, r["id"])
    img = f"""<img src="{_P}/pic/{bid}/{r["id"]}/{first[0].stem}?size=thumb" loading="lazy" alt="">""" if first else "<span>&#x1F9FE;</span>"
    state = {"waiting": "waiting", "queued": "queued" + (f" (try {r['tries'] + 1})" if r["tries"] else ""), "reading": "reading&#x2026;", "check": "to check", "problem": "problem", "bin": "in the bin", "done": f"""&#x1F4C1; {_esc(r["folder"])}"""}[r["status"]]
    title = _esc(r["merchant"]) or f"""<i class="dim">{_esc(r["note"]) or "not read yet"}</i>"""
    return f"""<div class="list-row row rc-line" {_vals("open", rid=r["id"])}><span class="rc-th">{img}</span><span class="grow"><b>{title}</b><br><span class="dim tiny">{_esc(r["rdate"]) or datetime.fromtimestamp(r["made"]).strftime("taken %b %d")} &#xB7; {state}{" &#xB7; " + _esc(r["category"]) if r["category"] else ""}</span>{f'<div class="err-box tiny pre-wrap">{_esc(r["error"])}</div>' if r["status"] in ("problem", "queued") and r["error"] else ""}</span><b class="rc-amt">{_money(r["total"], r["currency"])}</b></div>"""

def _list_html(bid: str, view: str, q: str = "") -> str:
    rows = _list(bid, view, q)
    acts = {"waiting": _btn("&#x25B6; Read waiting", "read_waiting"), "problem": _btn("&#x21BB; Try all again", "retry_all"), "bin": _btn("Empty the bin for good", "bin_empty", "ui-btn", confirm=f"Delete the {len(rows)} receipts in the bin and their pictures for good? This cannot be undone.") if rows else ""}.get(view, "")
    total = sum(r["total"] or 0 for r in rows)
    return f"""<div id="rc-list" hx-get="{_P}/list" hx-trigger="rc-changed from:document" hx-swap="outerHTML" hx-include="[name='q']">
                   <div class="row" style="margin:.3rem 0">{acts}<span class="grow dim tiny">{len(rows)} receipt{"s" if len(rows) != 1 else ""}{f" &#xB7; total {_money(total)}" if total else ""}</span><a class="chip" href="{_P}/export.csv?view={_esc(view)}" download>&#x2B07; CSV</a></div>
                   {"".join(_line(bid, r) for r in rows) or '<div class="list-empty dim">Nothing here.</div>'}
               </div>"""

def _field_html(bid: str, r: dict, name: str, label: str, kind: str, s: dict) -> str:
    """One field of the check form, saved as soon as it changes; what the reading proposed is shown under it when it differs."""
    v, was = r.get(name), r["proposed"].get(name)
    attrs = f"""name="{name}" class="module-select" hx-post="/im/in" hx-trigger="change" hx-swap="none" hx-vals='{_esc(json.dumps({"type": "receipts_field", "lvl": 1, "rid": r["id"], "field": name}))}'"""
    if kind == "category": ctl = f"""<input type="text" {attrs} value="{_esc(v)}" list="rc-cats">"""
    elif kind == "long": ctl = f"""<textarea {attrs} rows="2">{_esc(v)}</textarea>"""
    elif kind == "number": ctl = f"""<input type="number" step="0.01" inputmode="decimal" {attrs} value="{"" if v is None else v}">"""
    else: ctl = f"""<input type="{kind}" {attrs} value="{_esc(v)}">"""
    note = f"""<div class="dim tiny">read as: {_esc(was) if was not in (None, "") else "(nothing)"}{" &#xB7; changed by hand" if name in r["edited"] else ""}</div>""" if name in r["proposed"] and str(was if was is not None else "") != str(v if v is not None else "") else ""
    return f"""<label>{label}{ctl}{note}</label>"""

def _detail_html(bid: str, r: dict) -> str:
    """A receipt opened: its pages beside the fields to check, what the reading said, and what can be done with it."""
    s, rid = _settings(bid), r["id"]
    pages = "".join(f"""<a href="{_P}/pic/{bid}/{rid}/{p.stem}" target="_blank" title="Open the picture full size"><img src="{_P}/pic/{bid}/{rid}/{p.stem}?size=view" alt="page {p.stem}" loading="lazy"></a>""" for p in _pages(bid, rid))
    cats = "".join(f"""<option value="{_esc(c)}"></option>""" for c in _cats(s))
    folder = r["folder"] if r["status"] == "done" else next((f for f in _folders(bid) if s["folder_by_category"] and f.lower() == (r["category"] or "").lower()), _folders(bid)[0])
    to = "".join(f"""<option value="{_esc(f)}"{" selected" if f == folder else ""}>{_esc(f)}</option>""" for f in _folders(bid))
    items = "".join(f"""<tr><td>{_esc(i["name"])}</td><td>{_esc(i["qty"] if i["qty"] is not None else "")}</td><td>{_esc(i["price"] if i["price"] is not None else "")}</td></tr>""" for i in r["items"])
    stand = {"waiting": "Waiting to be read.", "queued": "Queued to be read" + (f""" - try {r["tries"] + 1}, after {datetime.fromtimestamp(r["next_try"]).strftime("%H:%M")}""" if r["tries"] else "") + ".", "reading": "Being read now&#x2026;", "check": "Read: check the fields, then file it.", "problem": "Reading failed after its tries.", "bin": "In the bin.", "done": f"""Filed in {_esc(r["folder"])}{f" by {_esc(r['checked_by'])}" if r["checked_by"] else ""}."""}[r["status"]]
    reread = _btn("&#x21BB; Read again", "reread", "ui-btn", confirm="Read it again? Fields you changed by hand stay as they are; the others take the new reading.", rid=rid) if r["status"] not in ("queued", "reading") else ""
    file_it = f"""<form class="row" hx-post="/im/in" hx-swap="none"><input type="hidden" name="type" value="receipts_file"><input type="hidden" name="lvl" value="1"><input type="hidden" name="rid" value="{rid}"><select name="folder" class="module-select">{to}</select><button class="ui-btn">{"&#x2714; Looks right - file it" if r["status"] != "done" else "Move"}</button></form>"""
    binned = _btn("Put back", "unbin", "ui-btn", rid=rid) if r["status"] == "bin" else _btn("&#x1F5D1; Delete", "bin", "ui-btn", confirm="Move this receipt to the bin? It can be put back until the bin is emptied.", rid=rid)
    fin = f"""<div class="dim tiny">Finance: {_esc(r["finance"])}</div>""" if r["finance"] else _btn("&#x1F4B0; Add to Finance", "finance_ask", "chip", rid=rid) if ENV["services"].get("finance") and r["total"] else ""
    said = f"""<details class="sec"><summary>What the reading said ({_esc(READ_SHORT.get(r["read_with"], r["read_with"]) or "-")})</summary>{f'<div class="info-bar tiny">Unsure: {_esc(r["unsure"])}</div>' if r["unsure"] else ""}<div class="quote-block mono tiny">{_esc(r["text"]) or "(no text)"}</div>{f'<details><summary class="tiny">The model&#39;s whole answer</summary><div class="quote-block mono tiny">{_esc(r["answer"])}</div></details>' if r["answer"] else ""}</details>""" if r["text"] or r["answer"] else ""
    return f"""<div class="rc-detail">
                   <div class="rc-pages">{pages or '<div class="dim">No pictures.</div>'}<div>{_btn("&#x2795; Add a page", "capture_more", "chip", rid=rid)}</div></div>
                   <div class="rc-form">
                       <div class="info-bar">{stand}</div>
                       {f'<div class="err-box pre-wrap tiny">{_esc(r["error"])}</div>' if r["error"] else ""}
                       <div class="settings-compact">{"".join(_field_html(bid, r, n, l, k, s) for n, l, k in FIELDS)}</div><datalist id="rc-cats">{cats}</datalist>
                       {f'<details class="sec"><summary>Items ({len(r["items"])})</summary><table class="data-table tiny"><tr><th>Item</th><th>Qty</th><th>Price</th></tr>{items}</table></details>' if r["items"] else ""}
                       {said}
                       {file_it if r["status"] != "bin" else ""}
                       <div class="row">{reread} {binned} {fin}</div><div id="rc-msg-{rid}"></div>
                   </div>
               </div>"""

def _modal(bid: str, rid: str) -> str:
    r = _get(bid, rid)
    return UI.modal("rc-open", r["merchant"] or "Receipt", _detail_html(bid, r), max_width="60rem", width="96%")

def _books_html(bid: str, user: str) -> str:
    """The books this login is in, the open one's name, members and folders."""
    mine, b, users = _my_books(user), _books()[bid], _real_users()
    switch = "".join(f"""<option value="{k}"{" selected" if k == bid else ""}>{_esc(v["name"])}</option>""" for k, v in mine.items())
    boxes = "".join(f"""<label><input type="checkbox" name="members" value="{_esc(u)}"{" checked" if u in b["members"] else ""}{" disabled" if u == user else ""}> {_esc(u)}</label>""" for u in users)
    form = lambda verb, body, btn: f"""<form class="row" hx-post="/im/in" hx-swap="none"><input type="hidden" name="type" value="receipts_{verb}"><input type="hidden" name="lvl" value="1">{body}<button class="ui-btn">{btn}</button></form>"""
    folders = "".join(f"""<span class="chip">{_esc(f)} {_btn("&#x2715;", "folder_drop", "chip", confirm=f"Take the folder {f} away? Receipts filed in it move to {_folders(bid)[0] if f != _folders(bid)[0] else (_folders(bid)[1:] or ['Filed'])[0]}.", name=f) if len(_folders(bid)) > 1 else ""}</span>""" for f in _folders(bid))
    return f"""<div class="sec"><b>Book</b> <span class="dim tiny">A book is one set of receipts shared by its members (each sees and checks all of it).</span>
                   {form("book_switch", f'<select name="book" class="module-select grow">{switch}</select>', "Open")}
                   {form("book_rename", f'<input type="text" name="name" class="module-select grow" value="{_esc(b["name"])}">', "Rename")}
                   {form("book_new", '<input type="text" name="name" class="module-select grow" placeholder="Name of a new book">', "New book")}
                   <form hx-post="/im/in" hx-swap="none"><input type="hidden" name="type" value="receipts_members"><input type="hidden" name="lvl" value="1"><div class="dim tiny">Members (you stay a member)</div><div class="rc-members">{boxes}</div><button class="ui-btn">Save members</button></form>
                   <div class="dim tiny" style="margin-top:.4rem">Folders (filed receipts are kept in one)</div><div class="row">{folders}</div>
                   {form("folder_add", '<input type="text" name="name" class="module-select grow" placeholder="New folder">', "Add folder")}
               </div>"""

EYES_N: dict = {}   # book -> how many models that can see the machines offered when its Settings were last drawn

def _read_note(bid: str, s: dict) -> str:
    """Under the reading settings: what the chosen Read with needs and whether it is there; with receipts in Problems, a way to read them again the way now set."""
    n = _counts(bid).get("problem", 0)
    again = f"""<div class="row"><span class="dim tiny grow">{n} receipts in Problems were tried the way set before.</span>{_btn("&#x21BB; Read them again now", "retry_all", "chip")}</div>""" if n else ""
    return (_eyes_note(EYES_N.get(bid, 0)) if s["read_with"] == "vision" else _ocr_note(s["read_with"])) + again

async def _settings_html(request, bid: str) -> str:
    missed = []
    eyes, writers = await asyncio.gather(_assets("vision", missed), _assets("chat", missed))
    s = _settings(bid)
    unasked = "".join(f"""<div class="dim tiny">Not asked: {_esc(m)}</div>""" for m in dict.fromkeys(missed))   # a machine that did not answer is said, not left out silently
    EYES_N[bid] = len(eyes)
    return f"""<div class="scroll-pane rc-settings">{_books_html(bid, _user(request))}
                   <form class="settings-compact sec" hx-post="/im/in" hx-trigger="change" hx-swap="none"><input type="hidden" name="type" value="receipts_settings"><input type="hidden" name="lvl" value="1"><b>Reading</b> <span class="dim tiny">(this book's; kept as you change them)</span>{_group(bid, eyes, writers).render(s)}</form>
                   <div id="rc-read-note">{_read_note(bid, s)}</div><div class="dim tiny">Models listed are what the portal's machines offer now. The reading goes only to those machines. A model missing here: Settings > Models > the model > <i>can do</i> says whether it sees pictures and why.</div>{unasked}
                   <div id="rc-set-said"></div>
               </div>"""

# --- Panel and tabs ---

async def _view(request) -> str: return await ENV["get_state"](request, scope="user", namespace="receipts", key="view") or "check"

async def _render_panel(request, state):
    bid, active = await _book(request), state.get("active", "capture")
    if active == "settings": return state, await _settings_html(request, bid)
    if active == "list":
        view = await _view(request)
        return state, f"""<div class="scroll-pane"><div id="rc-stages-wrap" hx-get="{_P}/stages" hx-trigger="rc-changed from:document" hx-swap="innerHTML">{_stages_html(bid, view)}</div>
                             <input type="search" name="q" class="module-select" style="width:100%" placeholder="Find: shop, note, category or any read text" hx-get="{_P}/list" hx-trigger="input changed delay:400ms, search" hx-target="#rc-list" hx-swap="outerHTML">{_list_html(bid, view)}</div>"""
    to = await ENV["get_state"](request, scope="user", namespace="receipts", key="to") or ""
    return state, f"""<div class="scroll-pane rc-cap-pane">{_capture_html(bid, to if to and _get(bid, to) else "")}<div id="rc-cap-counts" hx-get="{_P}/cap_counts" hx-trigger="rc-changed from:document">{_cap_counts_html(bid)}</div></div>"""

def _cap_counts_html(bid: str) -> str:
    """Under the capture: how many receipts wait on a person, with a way to them."""
    n = _counts(bid)
    if not (n.get("check") or n.get("problem") or n.get("waiting")): return ""
    return f"""<div class="info-bar">{n.get("check", 0)} to check{f", {n.get('waiting', 0)} waiting" if n.get("waiting") else ""}{f", {n.get('problem', 0)} with problems" if n.get("problem") else ""} {_btn("See them", "view", "chip", view="check", tab=1)}</div>"""

async def _show(request, imr, view: str = None):
    """Redraws the list tab's stages and list for this login (after anything that moved receipts)."""
    bid, view = await _book(request), view or await _view(request)
    return imr.oob(_stages_html(bid, view), "rc-stages-wrap").raw(_list_html(bid, view).replace('<div id="rc-list"', '<div id="rc-list" hx-swap-oob="true"', 1))

# --- Intent handlers ---

async def _mine(request, payload) -> tuple:
    """(book, receipt) for a handler, refused when this login is not a member of the open book."""
    bid = await _book(request)
    if not _member(_user(request), bid): raise ValueError("not a member of this book")
    return bid, (_get(bid, payload["rid"]) if payload.get("rid") else None)

async def _h_capture(request, payload, imr):
    bid, _ = await _mine(request, payload)
    ups = [u for u in (payload.get("pic") if isinstance(payload.get("pic"), list) else [payload.get("pic")]) if hasattr(u, "read")]
    if not ups: return imr.oob('<div class="err-box">No picture came with it - try again.</div>', "rc-said")
    rid = payload.get("to") if payload.get("to") and _get(bid, payload["to"]) else uuid.uuid4().hex[:12]
    if not _get(bid, rid):
        with _db(bid) as c: c.execute("INSERT INTO receipts (id, made, by, status, folder, note) VALUES (?,?,?,?,?,?)", (rid, time.time(), _user(request), "queued" if _settings(bid)["when"] == "now" else "waiting", "", str(payload.get("note") or "").strip()))
    elif payload.get("note"): _set(bid, rid, note=(_get(bid, rid)["note"] + "\n" + str(payload["note"]).strip()).strip())
    for u in ups: await _keep_picture(bid, rid, u)
    r = _get(bid, rid)
    _set(bid, rid, pages=len(_pages(bid, rid)), **({"status": "queued" if _settings(bid)["when"] == "now" else "waiting", "next_try": 0, "tries": 0} if r["status"] in ("check", "problem") and payload.get("to") else {}))   # a page added after reading: read again with it (fields changed by hand stay)
    WAKE.set()
    await _changed(bid)
    return imr.oob(_capture_html(bid, payload.get("to") or "", said=_saved_html(bid, rid)), "rc-capture", swap="outerHTML")

async def _h_capture_more(request, payload, imr):
    """The capture tab, set to add pages to this receipt until Done is pressed."""
    bid, r = await _mine(request, payload)
    await ENV["set_state"](request, r["id"], scope="user", namespace="receipts", key="to")
    await TM._focus(request, {"id": "capture"}, imr)
    return imr.oob("", "rc-open-slot")

async def _h_capture_new(request, payload, imr):
    bid, _ = await _mine(request, payload)
    await ENV["set_state"](request, "", scope="user", namespace="receipts", key="to")
    return imr.oob(_capture_html(bid), "rc-capture", swap="outerHTML")

async def _h_view(request, payload, imr):
    await ENV["set_state"](request, payload["view"], scope="user", namespace="receipts", key="view")
    if payload.get("tab"): return await TM._focus(request, {"id": "list"}, imr)
    return await _show(request, imr, payload["view"])

async def _h_open(request, payload, imr):
    bid, r = await _mine(request, payload)
    return imr.oob(_modal(bid, r["id"]), "rc-open-slot")

async def _h_field(request, payload, imr):
    """A field changed by hand: kept, and marked so a later reading leaves it."""
    bid, r = await _mine(request, payload)
    name, v = payload["field"], str(payload.get(payload["field"], "")).strip()
    if name not in {n for n, _, _ in FIELDS}: raise ValueError(f"no field {name}")
    try: v = (round(float(v.replace(",", "")), 2) if v else None) if name in NUMBERS else v
    except ValueError: return imr.oob(f'<div class="err-box">{_esc(v)} is not a number</div>', f"rc-msg-{r['id']}")
    _set(bid, r["id"], **{name: v, "edited": sorted({*r["edited"], name})})
    await _changed(bid)
    return imr

async def _h_file(request, payload, imr):
    bid, r = await _mine(request, payload)
    if payload["folder"] not in _folders(bid): raise ValueError(f"no folder {payload['folder']}")
    _set(bid, r["id"], status="done", folder=payload["folder"], checked_by=_user(request), checked_at=time.time(), error="")
    await _changed(bid)
    nxt = next((x for x in _list(bid, "check") if x["id"] != r["id"]), None)   # the next one to check opens at once, so a pile is gone through in one go
    return imr.oob(_modal(bid, nxt["id"]) if nxt else "", "rc-open-slot")

async def _h_reread(request, payload, imr):
    bid, r = await _mine(request, payload)
    _set(bid, r["id"], status="queued", tries=0, next_try=0, error="")
    WAKE.set()
    await _changed(bid)
    return imr.oob(_modal(bid, r["id"]), "rc-open-slot")

async def _h_bin(request, payload, imr):
    bid, r = await _mine(request, payload)
    _set(bid, r["id"], status="bin", was=r["status"])
    await _changed(bid)
    return imr.oob("", "rc-open-slot")

async def _h_unbin(request, payload, imr):
    bid, r = await _mine(request, payload)
    _set(bid, r["id"], status=r["was"] if r["was"] and r["was"] != "bin" else "check", was="")
    await _changed(bid)
    return imr.oob(_modal(bid, r["id"]), "rc-open-slot")

async def _h_bin_empty(request, payload, imr):
    """Deletes for good what is in the bin: rows and pictures."""
    bid, _ = await _mine(request, payload)
    gone = [r["id"] for r in _list(bid, "bin")]
    for rid in gone: shutil.rmtree(_pics(bid, rid), ignore_errors=True)
    with _db(bid) as c: c.executemany("DELETE FROM receipts WHERE id=? AND status='bin'", [(x,) for x in gone])
    await _changed(bid)
    return imr

async def _h_read_waiting(request, payload, imr):
    bid, _ = await _mine(request, payload)
    with _db(bid) as c: c.execute("UPDATE receipts SET status='queued', next_try=0 WHERE status='waiting'")
    WAKE.set()
    await _changed(bid)
    return imr

async def _h_retry_all(request, payload, imr):
    bid, _ = await _mine(request, payload)
    with _db(bid) as c: c.execute("UPDATE receipts SET status='queued', tries=0, next_try=0 WHERE status='problem'")
    WAKE.set()
    await _changed(bid)
    return imr

def _finance_line(r: dict) -> str:
    """The Finance command for this receipt: an expense already paid, of its total, on its date, labelled with its shop."""
    d = r["rdate"] if re.fullmatch(r"\d{4}-\d\d-\d\d", r["rdate"] or "") else "today"
    return f"""expense {r["total"]:.2f} {d} {r["merchant"] or r["category"] or "receipt"}"""

async def _h_finance_ask(request, payload, imr):
    """What Finance would add, read by Finance itself (nothing is added yet), with a button to add it."""
    bid, r = await _mine(request, payload)
    said = await ENV["services"]["finance"]["command"]["parse"](request, _finance_line(r), {})
    if said.get("error"): return imr.oob(f"""<div class="err-box">Finance: {_esc(said["error"])}</div>""", f"rc-msg-{r['id']}")
    return imr.oob(f"""<div class="info-bar">Finance would add: {_esc(said["summary"])} {_btn("Add it", "finance_add", "ui-btn", rid=r["id"])} {_btn("Not now", "open", "chip", rid=r["id"])}</div>""", f"rc-msg-{r['id']}")

async def _h_finance_add(request, payload, imr):
    bid, r = await _mine(request, payload)
    said = await ENV["services"]["finance"]["command"]["parse"](request, _finance_line(r), {})
    if said.get("error"): return imr.oob(f"""<div class="err-box">Finance: {_esc(said["error"])}</div>""", f"rc-msg-{r['id']}")
    try: done = await ENV["services"]["finance"]["command"]["run"](request, said["args"])
    except ValueError as e: return imr.oob(f"""<div class="err-box">Finance: {_esc(e)}</div>""", f"rc-msg-{r['id']}")
    _set(bid, r["id"], finance=f"""{done} ({datetime.now().strftime("%Y-%m-%d %H:%M")}, {_user(request)})""")
    return imr.oob(_modal(bid, r["id"]), "rc-open-slot")

async def _h_settings(request, payload, imr):
    bid, _ = await _mine(request, payload)
    g = _group(bid)
    try: g.save(payload)
    except BI.SettingsError as e: return imr.oob(f'<div class="err-box">{_esc(e)}</div>', "rc-set-said")
    WAKE.set()
    return imr.oob(f"""<div class="dim tiny">Kept {datetime.now().strftime("%H:%M:%S")}.</div>""", "rc-set-said").oob(_read_note(bid, _settings(bid)), "rc-read-note")   # the note follows Read with as it changes

async def _redraw_settings(request, imr):
    return imr.oob(await _settings_html(request, await _book(request)), "rc-panel")

async def _h_book_switch(request, payload, imr):
    if not _member(_user(request), payload["book"]): raise ValueError("not a member of that book")
    await ENV["set_state"](request, payload["book"], scope="user", namespace="receipts", key="book")
    return await _redraw_settings(request, imr)

async def _h_book_new(request, payload, imr):
    if not str(payload.get("name") or "").strip(): return imr
    await ENV["set_state"](request, _new_book(_user(request), payload["name"].strip()), scope="user", namespace="receipts", key="book")
    return await _redraw_settings(request, imr)

async def _h_book_rename(request, payload, imr):
    bid, _ = await _mine(request, payload)
    b = _books()
    b[bid]["name"] = str(payload.get("name") or "").strip() or b[bid]["name"]
    _save_books(b)
    return await _redraw_settings(request, imr)

async def _h_members(request, payload, imr):
    """The book's members as ticked; whoever saves stays a member, and only portal logins are kept."""
    bid, _ = await _mine(request, payload)
    b, real = _books(), set(_real_users())
    b[bid]["members"] = sorted({_user(request), *(m for m in BI.as_name_list(payload.get("members")) if m in real)})
    _save_books(b)
    return await _redraw_settings(request, imr)

async def _h_folder_add(request, payload, imr):
    bid, _ = await _mine(request, payload)
    name, b = str(payload.get("name") or "").strip(), _books()
    if name and name not in _folders(bid): b[bid]["folders"] = [*_folders(bid), name]
    _save_books(b)
    return await _redraw_settings(request, imr)

async def _h_folder_drop(request, payload, imr):
    """A folder taken away: what was filed in it moves to the first remaining folder, so nothing is lost."""
    bid, _ = await _mine(request, payload)
    b, rest = _books(), [f for f in _folders(bid) if f != payload["name"]] or ["Filed"]
    with _db(bid) as c: c.execute("UPDATE receipts SET folder=? WHERE folder=?", (rest[0], payload["name"]))
    b[bid]["folders"] = rest
    _save_books(b)
    await _changed(bid)
    return await _redraw_settings(request, imr)

# --- Routes ---

@router.get("/", response_class=HTMLResponse)
async def index(request: Request):
    state = await TM._load(request)
    state["tabs"] = {**{k: dict(v) for k, v in TM.empty["tabs"].items()}, **state["tabs"]}   # tabs added since this person's tab state was saved
    await TM._save(request, state)
    state, panel = await _render_panel(request, TM.next_active(state))
    bar = await TM.tab_bar_fn(state, "rc-tab-bar", "receipts", 1, allow_new=False, closable=False)
    return ENV["templates"].TemplateResponse(name="base.html", request=request, context={"request": request, "user": request.state.user, "nesting_level": 1, "shell_id": IM.branch_id,
        "toolbars": {"top": UI.toolbar(side="top", content=bar, size="2.5rem", id="rc-top", nesting_level=1, start_open=True, locked=True)},
        "content": f"""<div id="rc-panel" style="height:100%;overflow:hidden">{panel}</div><div id="rc-open-slot"></div>""", "extra_css": CSS})   # rc-open-slot: an opened receipt is swapped in here

@router.get("/list", response_class=HTMLResponse)
async def list_part(request: Request, q: str = ""):
    bid = await _book(request)
    return HTMLResponse(_list_html(bid, await _view(request), q.strip()))

@router.get("/stages", response_class=HTMLResponse)
async def stages_part(request: Request): return HTMLResponse(_stages_html(await _book(request), await _view(request)))

@router.get("/cap_counts", response_class=HTMLResponse)
async def cap_counts(request: Request): return HTMLResponse(_cap_counts_html(await _book(request)))

@router.get("/pic/{bid}/{rid}/{n}")
async def picture(request: Request, bid: str, rid: str, n: str, size: str = ""):
    """A page of a receipt for members of its book: as taken, or a small (thumb) or screen-sized (view) copy."""
    if not _member(_user(request), bid) or not re.fullmatch(r"[0-9a-f]+", rid) or not re.fullmatch(r"\d+", n): return Response(status_code=404)
    p = next((x for x in _pages(bid, rid) if x.stem == n), None)
    if not p: return Response(status_code=404)
    if size == "thumb": return FileResponse(_thumb(p), media_type="image/jpeg")
    if size == "view":
        try: return Response(_jpeg(p, 1400, 82), media_type="image/jpeg")
        except ValueError: return FileResponse(p)
    return FileResponse(p)

@router.get("/export.csv")
async def export_csv(request: Request, view: str = "all"):
    """The receipts of one place (as listed) as a CSV file: one row each, items joined in one column."""
    bid, out = await _book(request), io.StringIO()
    w = csv.writer(out)
    w.writerow(["taken", "by", "status", "folder", *(l for _, l, _ in FIELDS), "items", "finance"])
    for r in _list(bid, view): w.writerow([datetime.fromtimestamp(r["made"]).isoformat(timespec="minutes"), r["by"], r["status"], r["folder"], *(r[n] for n, _, _ in FIELDS), "; ".join(f"""{i["name"]} {i["qty"] or ""} {i["price"] or ""}""".strip() for i in r["items"]), r["finance"]])
    return Response(out.getvalue(), media_type="text/csv", headers={"Content-Disposition": f"""attachment; filename="receipts-{view.replace(":", "-")}-{date.today()}.csv\""""})

# --- Init ---

def init_module(env: dict):
    global UI, BI, IM, TM, AV, PROV, BOOKS_DIR, WAKE
    ENV.update(env)
    UI, BI = env["templates"].env.globals["UI"], env["tools"]["built_ins"]
    AV, PROV = env["tools"]["aviary"].AVIARY, env["tools"]["aviary"].providers
    AV.lib.shipped.append(Path(__file__).parent / "library")
    BOOKS_DIR = Path(env["data_dir"]) / "books"
    BOOKS_DIR.mkdir(parents=True, exist_ok=True)
    for bid in _books(): _make_store(bid)   # a column added in a later version is added here
    WAKE = asyncio.Event()
    IM = env["InterfaceManager"](nesting_level=1, db_path=f"""{env["data_dir"]}/im_registry.db""")
    TM = BI.TabManager(namespace="receipts", tab_bar_id="rc-tab-bar", content_id="rc-panel", render_content_fn=_render_panel, intent_prefix="receipts", IM=IM, scope="user", nesting_level=1, allow_new=False, closable=False,
                       empty={"tabs": {"capture": {"id": "capture", "order": 0, "label": "Capture", "icon": "&#x1F4F7;"}, "list": {"id": "list", "order": 1, "label": "Receipts", "icon": "&#x1F9FE;"}, "settings": {"id": "settings", "order": 2, "label": "Settings", "icon": "&#x2699;"}}, "active": "capture"})
    IM.scripts.update({f"receipts_{k}": [fn] for k, fn in {"capture": _h_capture, "capture_more": _h_capture_more, "capture_new": _h_capture_new, "view": _h_view, "open": _h_open, "field": _h_field, "file": _h_file, "reread": _h_reread, "bin": _h_bin, "unbin": _h_unbin, "bin_empty": _h_bin_empty,
                                                          "read_waiting": _h_read_waiting, "retry_all": _h_retry_all, "finance_ask": _h_finance_ask, "finance_add": _h_finance_add, "settings": _h_settings, "book_switch": _h_book_switch, "book_new": _h_book_new, "book_rename": _h_book_rename, "members": _h_members, "folder_add": _h_folder_add, "folder_drop": _h_folder_drop}.items()})
    async def start():
        t = asyncio.create_task(_worker())
        TASKS.add(t)
        t.add_done_callback(TASKS.discard)
    env["register_startup"](start)
    env["register_service"]("receipts", {"counts": lambda user: {k: sum(_counts(b).get(k, 0) for b in _my_books(user)) for k in ("check", "problem", "waiting")}})   # for summary views (Muninn's Today): how many receipts wait on a person
    print(f"""[receipts] ready | books: {len(_books())} | text recognition: {tesseract_found() or "not installed"}""")

CSS = """
.rc-capture { display:flex; flex-direction:column; gap:.5rem; max-width:40rem; margin:0 auto; }
.rc-pick { gap:.5rem; }
.rc-big { flex:1 1 10rem; display:flex; align-items:center; justify-content:center; min-height:5rem; font-size:1.1rem; cursor:pointer; text-align:center; }
.rc-saved { padding:.5rem .7rem; }
.rc-stages { gap:.25rem; margin-bottom:.3rem; }
.rc-stages .rc-on { background:var(--accent); color:var(--bg); }
.rc-sep { flex-basis:100%; height:0; }
.rc-line { cursor:pointer; gap:.5rem; align-items:flex-start; flex-wrap:nowrap; }
.rc-th { flex:0 0 3rem; height:3rem; overflow:hidden; border-radius:var(--radius); display:flex; align-items:center; justify-content:center; background:var(--glass); }
.rc-th img { width:100%; height:100%; object-fit:cover; }
.rc-amt { white-space:nowrap; }
.rc-detail { display:flex; flex-wrap:wrap; gap:.7rem; }
.rc-pages { flex:1 1 16rem; display:flex; flex-direction:column; gap:.3rem; max-height:75vh; overflow-y:auto; }
.rc-pages img { width:100%; border-radius:var(--radius); }
.rc-form { flex:1 1 18rem; min-width:0; display:flex; flex-direction:column; gap:.4rem; }
.rc-members { display:flex; flex-wrap:wrap; gap:.2rem .8rem; font-size:.8rem; }
"""
