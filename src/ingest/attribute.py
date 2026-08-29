"""Attribute a PDF to a Church Father + Work — grounded, never invented.

A curated Father registry (canonical name → slug, tradition, era, aliases) is
matched against the filename and the document's opening text. A confident match
yields the Father + a Work derived from the title. No confident match →
``None`` (the caller QUARANTINES it for review). We do NOT guess an author, and
we do NOT ingest publisher-preview stubs or non-patristic noise.

Adding coverage = adding a registry row. The matcher generalises to any of that
Father's texts; it is not keyed to specific filenames.
"""
from __future__ import annotations

import re
from dataclasses import dataclass


@dataclass
class Attribution:
    father_slug: str
    father_name: str
    tradition: str
    era: str
    work_slug: str
    work_title: str
    confidence: float
    matched_on: str


# canonical → (slug, tradition, era, [aliases as lowercase substrings])
# tradition ids match the corpus gate (eastern_orthodox / roman_catholic / …).
FATHERS: dict[str, tuple[str, str, str, list[str]]] = {
    "Clement of Alexandria": ("clement-of-alexandria", "eastern_orthodox", "ante-nicene-2c",
        ["clement of alexand", "clementofalexand", "clement-of-alexandria", "titus flavius clemens"]),
    "Origen": ("origen", "eastern_orthodox", "ante-nicene-3c", ["origen", "origenes"]),
    "Athanasius of Alexandria": ("athanasius", "eastern_orthodox", "nicene-4c",
        ["athanasius", "athanasios", "life of antony", "on the incarnation"]),
    "Cyril of Jerusalem": ("cyril-of-jerusalem", "eastern_orthodox", "nicene-4c",
        ["cyril of jerusalem", "catechetical lectures", "catechetical-lectures"]),
    "Cyril of Alexandria": ("cyril-of-alexandria", "eastern_orthodox", "post-nicene-5c",
        ["cyril of alexandria"]),
    "John Chrysostom": ("john-chrysostom", "eastern_orthodox", "post-nicene-4c",
        ["chrysostom", "chrysostomos", "golden mouth"]),
    "Basil the Great": ("basil-the-great", "eastern_orthodox", "nicene-4c",
        ["basil the great", "basil of caesarea", "st basil", "hexaemeron"]),
    "Gregory of Nazianzus": ("gregory-of-nazianzus", "eastern_orthodox", "nicene-4c",
        ["gregory of nazianz", "gregory nazianzen", "theologian orations"]),
    "Gregory of Nyssa": ("gregory-of-nyssa", "eastern_orthodox", "nicene-4c",
        ["gregory of nyssa", "life of moses"]),
    "Evagrius Ponticus": ("evagrius-ponticus", "eastern_orthodox", "desert-4c",
        ["evagrius", "evagrios", "ponticus", "ponticos", "praktikos"]),
    "Methodius of Olympus": ("methodius-of-olympus", "eastern_orthodox", "ante-nicene-3c",
        ["methodius", "methodios", "symposium", "on the leech", "de cibis"]),
    "Dionysius the Areopagite": ("dionysius-areopagite", "eastern_orthodox", "post-nicene-5c",
        ["dionysius", "areopagite", "divine names", "mystical theology", "pseudo-dionysius"]),
    "Maximus the Confessor": ("maximus-the-confessor", "eastern_orthodox", "byzantine-7c",
        ["maximus the confessor", "maximos the confessor", "ambigua", "mystagogy"]),
    "John of Damascus": ("john-of-damascus", "eastern_orthodox", "byzantine-8c",
        ["john of damasc", "john damascene", "orthodox faith", "damaskos"]),
    "Symeon the New Theologian": ("symeon-the-new-theologian", "eastern_orthodox", "byzantine-11c",
        ["symeon the new theolog", "simeon the new theolog"]),
    "Gregory Palamas": ("gregory-palamas", "eastern_orthodox", "byzantine-14c",
        ["palamas", "triads", "hesychast"]),
    "Dorotheos of Gaza": ("dorotheos-of-gaza", "eastern_orthodox", "byzantine-6c",
        ["dorotheos", "dorotheus", "abba dorotheos", "discourses and sayings"]),
    "Isaac the Syrian": ("isaac-the-syrian", "eastern_orthodox", "syriac-7c",
        ["isaac the syrian", "isaac of nineveh", "ascetical homilies"]),
    "Ephrem the Syrian": ("ephrem-the-syrian", "eastern_orthodox", "syriac-4c",
        ["ephrem", "ephraim", "the syrian"]),
    "Andrew of Crete": ("andrew-of-crete", "eastern_orthodox", "byzantine-8c",
        ["andrew of crete", "great canon"]),
    "John Climacus": ("john-climacus", "eastern_orthodox", "byzantine-7c",
        ["climacus", "klimakos", "ladder of divine ascent"]),
    "Irenaeus of Lyons": ("irenaeus", "eastern_orthodox", "ante-nicene-2c",
        ["irenaeus", "irenaios", "against heresies", "adversus haereses"]),
    "Ignatius of Antioch": ("ignatius-of-antioch", "eastern_orthodox", "apostolic-2c",
        ["ignatius of antioch", "ignatios"]),
    "Justin Martyr": ("justin-martyr", "eastern_orthodox", "ante-nicene-2c",
        ["justin martyr", "first apology", "dialogue with trypho"]),
    "Tertullian": ("tertullian", "roman_catholic", "ante-nicene-3c-latin", ["tertullian"]),
    "Cyprian of Carthage": ("cyprian-of-carthage", "roman_catholic", "ante-nicene-3c-latin",
        ["cyprian"]),
    "Augustine of Hippo": ("augustine-of-hippo", "roman_catholic", "post-nicene-5c-latin",
        ["augustine", "augustinus", "confessions", "city of god", "de trinitate"]),
    "Jerome": ("jerome", "roman_catholic", "post-nicene-5c-latin", ["jerome", "hieronymus"]),
    "Ambrose of Milan": ("ambrose-of-milan", "roman_catholic", "nicene-4c-latin",
        ["ambrose", "ambrosius"]),
    "Gregory the Great": ("gregory-the-great", "roman_catholic", "post-nicene-6c-latin",
        ["gregory the great", "pope gregory", "dialogues", "pastoral rule", "moralia"]),
    "Leo the Great": ("leo-the-great", "roman_catholic", "post-nicene-5c-latin",
        ["leo the great", "pope leo", "tome of leo"]),
    "Prosper of Aquitaine": ("prosper-of-aquitaine", "roman_catholic", "post-nicene-5c-latin",
        ["prosper of aquitaine", "call of all nations"]),
    "John Cassian": ("john-cassian", "roman_catholic", "desert-5c-latin",
        ["cassian", "conferences", "institutes"]),
}

# collapse the registry into (alias, canonical) sorted longest-first so
# "gregory of nyssa" wins over a bare "gregory".
_ALIASES: list[tuple[str, str]] = sorted(
    ((a, name) for name, (_s, _t, _e, al) in FATHERS.items() for a in al),
    key=lambda x: -len(x[0]),
)

# publisher preview / non-patristic noise signals in a filename
_NOISE_NAME = re.compile(r"preview-\d|front-\d|sample|flyer|catalog|order.?form|brochure", re.I)
_SLUG_STRIP = re.compile(r"[^a-z0-9]+")


def _norm(s: str) -> str:
    return _SLUG_STRIP.sub(" ", s.lower()).strip()


def slugify(s: str) -> str:
    return _SLUG_STRIP.sub("-", s.lower()).strip("-")[:80] or "untitled"


def _title_from_filename(fname: str) -> str:
    base = re.sub(r"\.pdf$", "", fname, flags=re.I)
    base = re.sub(r"^[a-z0-9.]+-", "", base)                 # drop host prefix
    base = re.sub(r"[_]+", " ", base)
    base = re.sub(r"[-]+", " ", base)
    base = re.sub(r"\s+", " ", base).strip()
    return base[:120] or fname


def attribute(filename: str, opening_text: str) -> Attribution | None:
    """Best-effort Father+Work. Returns None (→ quarantine) when unsure."""
    if _NOISE_NAME.search(filename):
        return None
    hay_name = _norm(filename)
    hay_text = _norm(opening_text[:6000])

    best: tuple[str, float, str] | None = None      # (canonical, conf, where)
    for alias, canonical in _ALIASES:
        a = _norm(alias)
        if a and a in hay_name:
            best = (canonical, 0.95, f"filename:{alias}"); break
    if best is None:
        for alias, canonical in _ALIASES:
            a = _norm(alias)
            if a and a in hay_text:
                best = (canonical, 0.75, f"text:{alias}"); break
    if best is None:
        return None

    canonical, conf, where = best
    slug, tradition, era, _al = FATHERS[canonical]
    title = _title_from_filename(filename)
    work_slug = f"{slug}--{slugify(title)}"
    return Attribution(
        father_slug=slug, father_name=canonical, tradition=tradition, era=era,
        work_slug=work_slug, work_title=title, confidence=conf, matched_on=where)
