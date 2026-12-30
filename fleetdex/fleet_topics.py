# -*- coding: utf-8 -*-
"""fleet_topics: topic classification for the Fleetdex index.

Fixed base taxonomy. Keyword scoring (weighted: title matches weigh more,
rare keywords weigh more, common keywords weigh less) so each page gets a
small, meaningful set of topics rather than every topic whose vocabulary
happens to appear once.
"""
import os, re, sqlite3, sys

HERE = os.path.dirname(os.path.abspath(__file__))
DB_FILE = os.environ.get("FLEET_INDEX_DB", os.path.join(HERE, "fleet-index.db"))

# topic -> (strong terms weight 3 [must-be-topical], weak terms weight 1 [supporting])
TAXONOMY = {
    "technology": (["software","programming","algorithm","api","database","linux","docker","kubernetes","github","javascript","python code","compiler","framework","server","network protocol","encryption","blockchain","web development","debugging","version control","operating system","cpu","gpu","embedded systems","firmware","microcontroller","virtualization"],
                   ["computer","internet","cloud","library","repository","hardware","protocol"]),
    "ai-ml": (["machine learning","neural network","deep learning","large language model","llm","transformer model","embedding model","retrieval augmented","fine-tuning","prompt engineering","natural language processing","computer vision","reinforcement learning","chatbot","semantic search","vector database","diffusion model","attention mechanism","tokenization","hallucination"],
              ["model","training","dataset","inference","classifier","regression","token","agent","benchmark"]),
    "recipes-food": (["recipe","ingredients","bake","cooking","sourdough","marinate","simmer","preheat","casserole","saute","roast vegetables","brine","spice blend","fermentation food","kimchi","kombucha","kefir","granola","canning food","dough","pastry","sauce","stock broth","seasoning","cuisine","meal prep","dessert"],
                     ["cook","cups","teaspoon","tablespoon","dish","meal","soup","stew","grilling","snack","bread","preserving"]),
    "gardening": (["garden","gardening","compost","seed","seedling","transplant","raised bed","cover crop","soil","fertilizer","pruning","tomato","squash","lettuce","brassica","crop rotation","growing zone","bolting","powdery mildew","aphid","hornworm","cold frame","frost date","mulch","perennial","succession planting","greenhouse","irrigation","seed packet","seed starting"],
                  ["harvest","planting","weeding","pest","nitrogen","soil ph","drip","annual","seed","seeding","sprout"]),
    "health-medicine": (["medical","medicine","diagnosis","patient","symptom","disease","infection","vaccine","medication","pharmacy","clinical trial","anaphylaxis","epinephrine","cpr","first aid","hypothermia","dehydration","fracture","antibiotic","dose","doctor","hospital","nutrition label","vitamin deficiency","mental health","therapy","injury"],
                        ["drug","virus","bacteria","dose","sleep","exercise","calorie","protein"]),
    "emergency-preparedness": (["emergency","disaster","survival","preparedness","evacuation","water storage","food storage","first aid kit","generator","flashlight","noaa weather","earthquake","hurricane","tornado","wildfire","blackout","outage","stockpile","bug-out","water purification","sanitizer","bleach ratio","shelter-in-place","ration"],
                               ["battery","radio","shelter","purification","bleach","filter"]),
    "science": (["physics","chemistry","biology","astronomy","geology","hypothesis","peer-reviewed","experiment","laboratory","telescope","microscope","evolution","genetics","quantum","thermodynamics","optics","molecule","cell biology","ecosystem","species","research paper","journal study","proton","neutron","galaxy","telemetry data"],
                ["arxiv","study","scientist","reaction","energy","climate","environment"]),
    "home-crafts": (["diy","woodworking","sewing","knitting","crochet","quilting","upholstery","carpentry","welding","soldering","3d printing","embroidery","leather craft","lathe","grout","wallpaper","furniture restoration","handmade","workshop tool"],
                    ["craft","painting","tile","plumbing","electrical","wiring","tool","workshop","restoration","furniture"]),
    "business-finance": (["business plan","accounting","bookkeeping","invoice","tax return","revenue","profit margin","pricing strategy","wholesale","startup","entrepreneur","marketing","sales funnel","supply chain","inventory management","budget","investment","interest rate","insurance","contract","compliance","regulation","license","permit","bookkeeping"],
                         ["business","finance","tax","customer","loan","legal","sales"]),
    "outdoors-recreation": (["camping","hiking","backpacking","sleeping bag","fishing","hunting","kayaking","canoeing","bouldering","mountain biking","skiing","snowboarding","campfire","dutch oven","backcountry","national park","birding","bear safety","trail mix","canoe","climbing route","topographic map"],
                            ["trail","tent","kayak","forest","wildlife","navigation","cycling"]),
    "education": (["curriculum","school","homeschool","classroom","lesson plan","study guide","exam","pedagogy","ambleside","textbook","syllabus","lecture","flashcard","tutor","student learning","grade level","educator"],
                  ["student","teacher","education","learning","college","university","degree","homework"]),
    "personal-development": (["productivity","habit formation","time management","mindfulness","meditation practice","self-improvement","career advice","resume","job interview","public speaking","leadership","goal setting","journaling","motivation","deliberate practice"],
                             ["focus","goal","career","writing","networking","mindset","communication"]),
    "automotive-transport": (["automotive","vehicle","engine oil","transmission","brake pad","tire pressure","oil change","obd","electric vehicle","motorcycle","road trip","logistics","shipping container","driving","car maintenance","diagnostic trouble code"],
                             ["car","truck","rv","boat","aircraft","engine","brake","tire","maintenance"]),
    "parenting-family": (["parenting","infant","toddler","newborn","pregnancy","sleep training","safe sleep","diaper","sick child","pediatric","teenager","child development","milestone","baby-led weaning","daycare"],
                         ["baby","child","children","kids","feeding","family","parent"]),
    "home-homestead": (["homestead","homesteading","poultry","chicken coop","goat","beekeeping","apiary","livestock","butchering","incubator","brooder","root cellar","off-grid","rainwater harvesting","well water","septic","barn","small farm","garden shed","meat processing","chickens","eggs fresh"],
                       ["farm","barn","solar","wind power","meat","eggs","cow"]),
}

_TOPIC_RE = {}

def _compile():
    if _TOPIC_RE: return
    for topic, (strong, weak) in TAXONOMY.items():
        s, w = [], []
        for kw in strong:
            kw = kw.lower().strip()
            s.append(re.escape(kw) if " " in kw else r"\b" + re.escape(kw) + r"\b")
        for kw in weak:
            kw = kw.lower().strip()
            w.append(re.escape(kw) if " " in kw else r"\b" + re.escape(kw) + r"\b")
        _TOPIC_RE[topic] = (re.compile("|".join(s)) if s else None,
                            re.compile("|".join(w)) if w else None)

def classify_text(title, body, min_score=4):
    """Score topics: strong term=3, weak term=1 (title hits count double).
    Keep topics scoring >= min_score. Returns [] if nothing scores."""
    _compile()
    title_l = (title or "").lower()
    body_l = ((body or "")).lower()
    body_l = re.sub(r"<[^>]+>", " ", body_l)[:200000]
    scores = {}
    for topic, (srx, wrx) in _TOPIC_RE.items():
        sc = 0
        if srx:
            sc += 3 * len(srx.findall(title_l)) * 2 + 3 * len(srx.findall(body_l))
        if wrx:
            sc += 1 * len(wrx.findall(title_l)) * 2 + 1 * len(wrx.findall(body_l))
        if sc >= min_score:
            scores[topic] = sc
    if not scores:
        return []
    # cap at 3 topics per page: highest scores
    ranked = sorted(scores.items(), key=lambda kv: -kv[1])[:3]
    return [t for t, _ in ranked]

def ensure_table(con):
    con.execute("CREATE TABLE IF NOT EXISTS page_topics (url TEXT NOT NULL, topic TEXT NOT NULL, PRIMARY KEY(url, topic))")
    con.execute("CREATE INDEX IF NOT EXISTS idx_pt_topic ON page_topics(topic)")

def classify_url(con, url):
    row = con.execute("SELECT title, body FROM pages WHERE url=?", (url,)).fetchone()
    if not row: return None
    topics = classify_text(row[0], row[1])
    con.execute("DELETE FROM page_topics WHERE url=?", (url,))
    for t in topics:
        con.execute("INSERT OR IGNORE INTO page_topics(url, topic) VALUES(?,?)", (url, t))
    return topics

def classify_all(con, log=None):
    ensure_table(con)
    urls = [r[0] for r in con.execute("SELECT url FROM pages")]
    n = 0
    for i, u in enumerate(urls):
        if classify_url(con, u): n += 1
        if log and (i+1) % 500 == 0: log("classified %d/%d (%d tagged)" % (i+1, len(urls), n))
    con.commit()
    return len(urls), n

def stats(con):
    ensure_table(con)
    rows = con.execute("SELECT topic, COUNT(*) FROM page_topics GROUP BY topic ORDER BY COUNT(*) DESC").fetchall()
    total = con.execute("SELECT COUNT(*) FROM pages").fetchone()[0]
    tagged = con.execute("SELECT COUNT(DISTINCT url) FROM page_topics").fetchone()[0]
    return total, tagged, rows

if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "stats"
    con = sqlite3.connect(DB_FILE, timeout=60)
    if cmd == "classify-all":
        total, tagged = classify_all(con, log=lambda m: print(m, flush=True))
        print("done: %d pages, %d tagged" % (total, tagged))
    elif cmd == "classify":
        print(classify_url(con, sys.argv[2]))
    else:
        total, tagged, rows = stats(con)
        print("pages=%d tagged=%d untagged=%d" % (total, tagged, total - tagged))
        for t, n in rows: print("%6d  %s" % (n, t))
    con.close()
