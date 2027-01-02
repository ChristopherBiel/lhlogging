#!/usr/bin/env python3
"""
Regenerate dashboard/places.json: the city, country, world region and position
of every airport with scheduled flights, for the maps and the Network tab of
/book. A city there is what a traveller calls it, so Tokyo is Haneda and Narita,
and Milan is not "Ferno (VA)".

    {"NRT": ["Tokyo", "JP", "Asia-Pacific", 35.77, 140.39, "Narita"], ...}

The last entry names the airport within its city. It is there for cities with
several, and where one may look for the other name (Oviedo's is Asturias).

Source: OurAirports (public domain), the list that also feeds
tools/load_airports.py; its municipality is corrected by CITY below, and
countries are put into regions by hand.

Usage:
    python3 tools/build_places.py            # writes dashboard/places.json
    python3 tools/build_places.py --show FRA,NRT,MXP
"""
import argparse
import csv
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_book_map import ROOT, fetch  # noqa: E402

OA_URL = "https://davidmegginson.github.io/ourairports-data/airports.csv"
OUT = ROOT / "dashboard" / "places.json"

# The airport's own name within its city, where there are several or one may look for it
AIRPORTS = {
    "Bangkok": {"BKK": "Suvarnabhumi", "DMK": "Don Mueang"},
    "Beijing": {"PEK": "Capital", "PKX": "Daxing"},
    "Belfast": {"BFS": "International", "BHD": "City"},
    "Brussels": {"BRU": "Zaventem", "CRL": "Charleroi"},
    "Buenos Aires": {"EZE": "Ezeiza", "AEP": "Aeroparque"},
    "Cairo": {"CAI": "International", "SPX": "Sphinx"},
    "Chicago": {"ORD": "O’Hare", "MDW": "Midway"},
    "Dubai": {"DXB": "International", "DWC": "Al Maktoum"},
    "Goa": {"GOI": "Dabolim", "GOX": "Mopa"},
    "Houston": {"IAH": "Intercontinental", "HOU": "Hobby"},
    "Istanbul": {"IST": "Istanbul Airport", "SAW": "Sabiha Gökçen"},
    "Jakarta": {"CGK": "Soekarno-Hatta", "HLP": "Halim"},
    "Johannesburg": {"JNB": "O. R. Tambo", "HLA": "Lanseria"},
    "Kuala Lumpur": {"KUL": "International", "SZB": "Subang"},
    "London": {"LHR": "Heathrow", "LGW": "Gatwick", "LCY": "City", "STN": "Stansted", "LTN": "Luton", "SEN": "Southend"},
    "Luanda": {"NBJ": "Agostinho Neto", "LAD": "Quatro de Fevereiro"},
    "Milan": {"MXP": "Malpensa", "LIN": "Linate", "BGY": "Bergamo"},
    "Moscow": {"SVO": "Sheremetyevo", "DME": "Domodedovo", "VKO": "Vnukovo", "ZIA": "Zhukovsky"},
    "New York": {"JFK": "JFK", "EWR": "Newark", "LGA": "LaGuardia"},
    "Osaka": {"KIX": "Kansai", "ITM": "Itami", "UKB": "Kobe"},
    "Oslo": {"OSL": "Gardermoen", "TRF": "Torp"},
    "Oviedo": {"OVD": "Asturias"},
    "Paris": {"CDG": "Charles de Gaulle", "ORY": "Orly", "BVA": "Beauvais"},
    "Reykjavik": {"KEF": "Keflavik", "RKV": "City"},
    "Rio de Janeiro": {"GIG": "Galeão", "SDU": "Santos Dumont"},
    "Rome": {"FCO": "Fiumicino", "CIA": "Ciampino"},
    "São Paulo": {"GRU": "Guarulhos", "CGH": "Congonhas", "VCP": "Viracopos"},
    "Seoul": {"ICN": "Incheon", "GMP": "Gimpo"},
    "Shanghai": {"PVG": "Pudong", "SHA": "Hongqiao"},
    "Stockholm": {"ARN": "Arlanda", "BMA": "Bromma", "NYO": "Skavsta"},
    "Taipei": {"TPE": "Taoyuan", "TSA": "Songshan"},
    "Tehran": {"IKA": "Imam Khomeini", "THR": "Mehrabad"},
    "Tenerife": {"TFS": "South", "TFN": "North"},
    "Tokyo": {"HND": "Haneda", "NRT": "Narita"},
    "Toronto": {"YYZ": "Pearson", "YTZ": "Billy Bishop"},
    "Warsaw": {"WAW": "Chopin", "WMI": "Modlin"},
    "Washington": {"IAD": "Dulles", "DCA": "Reagan"},
}
# What the list calls by the village, the province or the local name
CITY = {
    "ACE": "Lanzarote", "ADA": "Adana", "ADB": "Izmir", "AGA": "Agadir", "AGP": "Málaga", "ALC": "Alicante",
    "ANU": "Antigua", "AOI": "Ancona", "AOK": "Karpathos", "ASR": "Kayseri", "ATH": "Athens", "AUA": "Aruba",
    "BAH": "Bahrain", "BAY": "Baia Mare", "BCN": "Barcelona", "BDS": "Brindisi", "BDU": "Bardufoss",
    "BHX": "Birmingham", "BIA": "Bastia", "BIO": "Bilbao", "BJL": "Banjul", "BJV": "Bodrum", "BLL": "Billund",
    "BOD": "Bordeaux", "BOG": "Bogotá", "BON": "Bonaire", "BSL": "Basel", "BVC": "Boa Vista", "BVE": "Brive",
    "BWK": "Brač", "CCS": "Caracas", "CFU": "Corfu", "CGN": "Cologne", "CHQ": "Chania", "CLY": "Calvi", "COV": "Adana",
    "CPH": "Copenhagen", "CRV": "Crotone", "CUN": "Cancún", "CUR": "Curaçao", "DEL": "Delhi", "DFW": "Dallas",
    "DJE": "Djerba", "DLM": "Dalaman", "DMM": "Dammam", "DPS": "Bali", "DSS": "Dakar", "DTM": "Dortmund",
    "DUS": "Düsseldorf", "EAP": "Basel", "EAS": "San Sebastián", "EBL": "Erbil", "ECN": "Nicosia", "EDI": "Edinburgh",
    "EFL": "Kefalonia", "ETZ": "Metz", "EVE": "Harstad-Narvik", "FAO": "Faro", "FDH": "Friedrichshafen", "FEZ": "Fez",
    "FIH": "Kinshasa", "FKB": "Karlsruhe", "FLR": "Florence", "FMO": "Münster", "FNA": "Freetown", "FNC": "Madeira",
    "FRA": "Frankfurt", "FSC": "Figari", "FUE": "Fuerteventura", "GCI": "Guernsey", "GDN": "Gdańsk", "GND": "Grenada",
    "GOA": "Genoa", "GOT": "Gothenburg", "GRZ": "Graz", "GVA": "Geneva", "GWT": "Sylt", "GYD": "Baku", "HAJ": "Hanover",
    "HDF": "Heringsdorf", "HEL": "Helsinki", "HER": "Heraklion", "HHN": "Hahn", "HKT": "Phuket", "IAR": "Yaroslavl",
    "IBZ": "Ibiza", "IOM": "Isle of Man", "ISB": "Islamabad", "IVL": "Ivalo", "JER": "Jersey", "JMK": "Mykonos",
    "JRO": "Kilimanjaro", "JSH": "Sitia", "JSI": "Skiathos", "JTR": "Santorini", "JYV": "Jyväskylä", "KBV": "Krabi",
    "KEM": "Kemi", "KGS": "Kos", "KIR": "Kerry", "KLU": "Klagenfurt", "KLX": "Kalamata", "KNO": "Medan",
    "KRK": "Kraków", "KTT": "Kittilä", "KVA": "Kavala", "KZR": "Kütahya", "LAS": "Las Vegas", "LCG": "A Coruña",
    "LEJ": "Leipzig", "LEN": "León", "LGG": "Liège", "LIS": "Lisbon", "LJU": "Ljubljana", "LLW": "Lilongwe",
    "LOP": "Lombok", "LPA": "Gran Canaria", "LRM": "La Romana", "LUG": "Lugano", "LUX": "Luxembourg", "LXA": "Lhasa",
    "LXS": "Lemnos", "LYS": "Lyon", "MAD": "Madrid", "MAH": "Menorca", "MAN": "Manchester", "MCO": "Orlando",
    "MFM": "Macau", "MIR": "Monastir", "MJT": "Lesbos", "MLA": "Malta", "MLE": "Malé", "MPL": "Montpellier",
    "MRS": "Marseille", "MRU": "Mauritius", "MUC": "Munich", "MVD": "Montevideo", "NAP": "Naples", "NCE": "Nice",
    "NCL": "Newcastle", "NDR": "Nador", "NGO": "Nagoya", "NOC": "Knock", "NTE": "Nantes", "NUE": "Nuremberg",
    "OLB": "Olbia", "OPO": "Porto", "OST": "Ostend", "OTP": "Bucharest", "OUD": "Oujda", "PAD": "Paderborn",
    "PAS": "Paros", "PDL": "Ponta Delgada", "PEG": "Perugia", "PER": "Perth", "PMI": "Palma de Mallorca",
    "PMO": "Palermo", "PNL": "Pantelleria", "PRG": "Prague", "PRN": "Pristina", "PSA": "Pisa", "PVK": "Preveza",
    "PXO": "Porto Santo", "RDU": "Raleigh", "RHO": "Rhodes", "RJK": "Rijeka", "RLG": "Rostock", "RMU": "Murcia",
    "RNN": "Bornholm", "RUN": "Réunion", "SCQ": "Santiago de Compostela", "SCU": "Santiago de Cuba", "SDJ": "Sendai",
    "SDQ": "Santo Domingo", "SEZ": "Seychelles", "SID": "Sal", "SJD": "Los Cabos", "SJO": "San José",
    "SJZ": "São Jorge", "SKB": "St Kitts", "SKG": "Thessaloniki", "SKP": "Skopje", "SKU": "Skyros",
    "SMA": "Santa Maria", "SMI": "Samos", "SPC": "La Palma", "SPU": "Split", "SSH": "Sharm el-Sheikh",
    "STR": "Stuttgart", "SUF": "Lamezia Terme", "SVD": "St Vincent", "SVQ": "Seville", "SXB": "Strasbourg",
    "SZY": "Olsztyn", "TAB": "Tobago", "TAR": "Taranto", "TER": "Terceira", "TGM": "Târgu Mureș", "TIA": "Tirana",
    "TIV": "Tivat", "TLS": "Toulouse", "TLV": "Tel Aviv", "TNG": "Tangier", "TPS": "Trapani", "TRN": "Turin",
    "TRS": "Trieste", "TZL": "Tuzla", "USM": "Koh Samui", "UVF": "St Lucia", "VCE": "Venice", "VIT": "Vitoria",
    "VOL": "Volos", "VRA": "Varadero", "VRN": "Verona", "VVO": "Vladivostok", "VXE": "São Vicente",
    "WRO": "Wrocław", "XRY": "Jerez", "YUL": "Montreal", "ZAG": "Zagreb", "ZNZ": "Zanzibar", "ZRH": "Zurich",
    "ZTH": "Zakynthos",
}
COUNTRY = {"BSL": "CH", "EAP": "CH"}  # Basel's airport lies in France
for _city, _ports in AIRPORTS.items():
    CITY.update(dict.fromkeys(_ports, _city))

MIDDLE_EAST = set("AE BH IL IQ IR JO KW LB OM PS QA SA SY YE".split())
# countries the list puts on another continent than a traveller would
EUROPE = set("CY TR RU".split())
REGION_OF = {"EU": "Europe", "AS": "Asia-Pacific", "OC": "Asia-Pacific", "AF": "Africa", "SA": "Latin America"}
NORTH = set("US CA GL PM BM".split())


def region(country, continent):
    if country in MIDDLE_EAST:
        return "Middle East"
    if country in EUROPE:
        return "Europe"
    if continent == "NA":
        return "North America" if country in NORTH else "Latin America"
    return REGION_OF.get(continent)


def city(code, municipality):
    """'Agadir (Temsia)' -> 'Agadir', 'Nice, Alpes-Maritimes' -> 'Nice'."""
    return CITY.get(code) or re.split(r"\s*[(,/]", municipality.strip())[0].strip() or code


def places(rows):
    rank = {"large_airport": 0, "medium_airport": 1, "small_airport": 2}
    ports, continents = {}, defaultdict(Counter)
    for r in rows:
        if not r["iata_code"] or r["type"] not in rank:
            continue
        continents[r["iso_country"]][r["continent"]] += 1
        # every airport with flights but the small ones, and whatever CITY names
        if r["iata_code"] in CITY or (r["scheduled_service"] == "yes" and r["type"] != "small_airport"):
            old = ports.get(r["iata_code"])
            if not old or rank[r["type"]] < rank[old["type"]]:
                ports[r["iata_code"]] = r
    out = {}
    for code, r in sorted(ports.items()):
        # a country belongs to one region, its islands included (the Canaries)
        reg = region(r["iso_country"], continents[r["iso_country"]].most_common(1)[0][0])
        name = city(code, r["municipality"])
        if reg:
            at = [round(float(r["latitude_deg"]), 2), round(float(r["longitude_deg"]), 2)]
            out[code] = [name, COUNTRY.get(code, r["iso_country"]), reg, *at] + ([AIRPORTS[name][code]] if code in AIRPORTS.get(name, ()) else [])
    return out


def main():
    ap = argparse.ArgumentParser(description="Regenerate dashboard/places.json")
    ap.add_argument("--show", help="print these airports instead of writing, e.g. FRA,NRT")
    args = ap.parse_args()
    with open(fetch(OA_URL, "ourairports.csv"), encoding="utf8") as f:
        found = places(csv.DictReader(f))
    if args.show:
        for code in args.show.split(","):
            print(code, found.get(code))
        return
    OUT.write_text("{\n" + ",\n".join(f"{json.dumps(c)}:{json.dumps(v, ensure_ascii=False, separators=(',', ':'))}"
                                      for c, v in found.items()) + "\n}\n", encoding="utf8")
    print(f"{OUT.relative_to(ROOT)}: {len(found)} airports, {OUT.stat().st_size // 1000} kB", file=sys.stderr)


if __name__ == "__main__":
    main()
