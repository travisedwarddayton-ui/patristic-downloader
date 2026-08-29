"""Seed generator: patristic authors x works x query templates -> DuckDuckGo queries.

The goal is breadth. We fan out a large list of Church Fathers and their major
works into `filetype:pdf` DuckDuckGo queries. Discovery dedupes the resulting
PDF URLs, so over-generating queries is fine and desirable.
"""
from __future__ import annotations

# Greek, Latin, Syriac, and Desert fathers + major councils/collections.
AUTHORS = [
    "Augustine of Hippo", "John Chrysostom", "Basil the Great", "Gregory of Nyssa",
    "Gregory of Nazianzus", "Athanasius of Alexandria", "Cyril of Alexandria",
    "Cyril of Jerusalem", "Origen", "Tertullian", "Ambrose of Milan", "Jerome",
    "Irenaeus of Lyons", "Justin Martyr", "Clement of Alexandria", "Clement of Rome",
    "Ignatius of Antioch", "Polycarp", "Cyprian of Carthage", "Hippolytus of Rome",
    "Lactantius", "Eusebius of Caesarea", "Ephrem the Syrian", "Isaac of Nineveh",
    "John of Damascus", "Maximus the Confessor", "Gregory the Great", "Leo the Great",
    "Gregory Palamas", "Symeon the New Theologian", "Dionysius the Areopagite",
    "Evagrius Ponticus", "John Cassian", "Athenagoras", "Theophilus of Antioch",
    "Melito of Sardis", "Novatian", "Arnobius", "Methodius of Olympus",
    "Gregory Thaumaturgus", "Dionysius of Alexandria", "Peter of Alexandria",
    "Macarius of Egypt", "Diadochos of Photiki", "Mark the Ascetic",
    "Nilus of Sinai", "Dorotheos of Gaza", "John Climacus", "Barsanuphius",
    "Theodoret of Cyrus", "Socrates Scholasticus", "Sozomen", "Palladius",
    "Sulpicius Severus", "Vincent of Lerins", "Prosper of Aquitaine",
    "Caesarius of Arles", "Boethius", "Cassiodorus", "Isidore of Seville",
    "Bede the Venerable", "Aphrahat", "Jacob of Serugh", "Severus of Antioch",
    "Anthony the Great", "Pachomius", "Shenoute", "Romanos the Melodist",
    "Andrew of Crete", "Germanus of Constantinople", "Theodore the Studite",
]

WORKS = [
    "Confessions", "City of God", "On the Trinity", "homilies", "commentary",
    "On the Incarnation", "Against Heresies", "Apology", "letters", "epistles",
    "On the Holy Spirit", "Hexaemeron", "orations", "catechetical lectures",
    "On First Principles", "Against Celsus", "Divine Institutes",
    "Ecclesiastical History", "Life of Antony", "Ladder of Divine Ascent",
    "Philokalia", "Ascetical homilies", "Mystagogy", "On the Divine Names",
    "sermons", "treatises", "Paedagogus", "Stromata", "Octavius",
    "On the Soul", "Prescription against Heretics", "On Baptism",
    "Panarion", "Institutes", "Conferences", "Dialogues",
]

# High-yield public-domain series (each volume is usually a single big PDF).
SERIES = (
    [f"Ante-Nicene Fathers volume {i}" for i in range(1, 11)] +
    [f"Nicene Post-Nicene Fathers series 1 volume {i}" for i in range(1, 15)] +
    [f"Nicene Post-Nicene Fathers series 2 volume {i}" for i in range(1, 15)] +
    ["Apostolic Fathers", "Patrologia Graeca Migne", "Patrologia Latina Migne",
     "Sources Chretiennes", "Loeb Classical Library Church Fathers",
     "Fathers of the Church Catholic University", "Desert Fathers sayings",
     "Apophthegmata Patrum", "Ancient Christian Writers"]
)

TEMPLATES = [
    '{a} filetype:pdf',
    '"{a}" {w} filetype:pdf',
    '{a} {w} pdf',
    '{s} filetype:pdf',
]


def build_queries() -> list[str]:
    q: set[str] = set()
    for a in AUTHORS:
        q.add(f"{a} filetype:pdf")
        for w in WORKS:
            q.add(f'"{a}" {w} filetype:pdf')
    for s in SERIES:
        q.add(f"{s} filetype:pdf")
        q.add(f"{s} pdf download")
    return sorted(q)


if __name__ == "__main__":
    qs = build_queries()
    print(f"{len(qs)} queries")
    for x in qs[:10]:
        print("  ", x)
