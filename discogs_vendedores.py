import argparse, time, csv, requests
from collections import defaultdict

WANTLIST = [
    ("Beach House", "Teen Dream"), ("Beach House", "Bloom"),
    ("Lush", "Split"), ("Lush", "Chorus"),
    ("My Bloody Valentine", "EP's 1988-1991"),
    ("Wire", "Pink Flag"), ("The Cure", "Pornography"),
    ("The Cure", "Kiss Me Kiss Me Kiss Me"), ("The Cure", "The Head on the Door"),
    ("Television", "Marquee Moon"), ("Nine Inch Nails", "Pretty Hate Machine"),
    ("Pixies", "Doolittle"), ("Pixies", "Surfer Rosa"),
    ("Pavement", "Slanted and Enchanted"), ("Dinosaur Jr", "You're Living All Over Me"),
    ("R.E.M.", "Murmur"), ("R.E.M.", "Reckoning"),
    ("Neutral Milk Hotel", "In the Aeroplane Over the Sea"),
    ("Slint", "Spiderland"), ("Nirvana", "Bleach"), ("Hole", "Live Through This"),
    ("Suede", "Suede"), ("The Smiths", "Strangeways, Here We Come"),
    ("The Smiths", "The World Won't Listen"), ("Morrissey", "Vauxhall and I"),
    ("Belle and Sebastian", "If You're Feeling Sinister"),
    ("Arctic Monkeys", "AM"), ("Radiohead", "The Bends"),
    ("Radiohead", "Amnesiac"), ("Radiohead", "In Rainbows"),
    ("Radiohead", "A Moon Shaped Pool"), ("PJ Harvey", "To Bring You My Love"),
    ("PJ Harvey", "Let England Shake"), ("Primal Scream", "Screamadelica"),
    ("Portishead", "Portishead"), ("Deerhunter", "Halcyon Digest"),
    ("Real Estate", "Days"), ("The National", "Alligator"), ("The National", "Boxer"),
    ("Tame Impala", "Lonerism"), ("Tame Impala", "Innerspeaker"),
    ("Sufjan Stevens", "Carrie & Lowell"), ("Wilco", "Yankee Hotel Foxtrot"),
    ("Beck", "Sea Change"), ("DJ Shadow", "Endtroducing....."),
    ("Caribou", "Our Love"), ("Sigur Ros", "( )"), ("Sigur Ros", "Takk..."),
    ("Iggy Pop", "Raw Power"), ("Patti Smith", "Horses"), ("Blondie", "Parallel Lines"),
    ("The Kinks", "Something Else by The Kinks"), ("Roxy Music", "Roxy Music"),
    ("David Bowie", "Aladdin Sane"), ("Daft Punk", "Discovery"),
]

COUNTRIES = ["Spain", "France", "Germany", "Netherlands", "Belgium"]
CONDITION_ORDER = {"M": 6, "NM": 5, "VG+": 4, "VG": 3, "G+": 2, "G": 1}

def search(artist, album, token):
    r = requests.get("https://api.discogs.com/database/search",
        params={"artist": artist, "release_title": album, "format": "CD", "type": "release", "per_page": 5},
        headers={"Authorization": f"Discogs token={token}", "User-Agent": "DiscogsOpt/1.0"})
    results = r.json().get("results", [])
    return results[0].get("id") if results else None

def get_listings(release_id, token, min_cond="VG+"):
    found = []
    for page in range(1, 4):
        r = requests.get(f"https://api.discogs.com/marketplace/listings",
            params={"release_id": release_id, "status": "For Sale", "per_page": 50, "page": page},
            headers={"Authorization": f"Discogs token={token}", "User-Agent": "DiscogsOpt/1.0"})
        if r.status_code != 200: break
        data = r.json()
        for l in data.get("listings", []):
            if l.get("ships_from") in COUNTRIES:
                cond = l.get("condition", "").replace(" (NM or M-)","").strip()
                if CONDITION_ORDER.get(cond, 0) >= CONDITION_ORDER.get(min_cond, 4):
                    found.append({"seller": l["seller"]["username"],
                        "country": l["ships_from"], "condition": cond,
                        "price": l["price"]["value"], "currency": l["price"]["currency"],
                        "listing_id": l["id"]})
        if page >= data.get("pagination", {}).get("pages", 1): break
        time.sleep(0.5)
    return found

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--token", required=True)
    args = parser.parse_args()
    sellers = defaultdict(list)
    for i, (artist, album) in enumerate(WANTLIST):
        print(f"[{i+1}/{len(WANTLIST)}] {artist} — {album}")
        rid = search(artist, album, args.token)
        if not rid: time.sleep(1); continue
        for l in get_listings(rid, args.token):
            sellers[l["seller"]].append({**l, "artist": artist, "album": album})
        time.sleep(1)
    results = sorted(sellers.items(), key=lambda x: len(x[1]), reverse=True)
    print("\n" + "="*60)
    for seller, items in results:
        if len(items) < 2: continue
        total = sum(i["price"] for i in items)
        print(f"\n{seller} ({items[0]['country']}) — {len(items)} discos — €{total:.2f}")
        for it in sorted(items, key=lambda x: x["price"]):
            print(f"  {it['artist']} — {it['album']} [{it['condition']}] {it['price']:.2f}")
            print(f"  discogs.com/sell/item/{it['listing_id']}")
    with open("vendedores.csv","w",newline="") as f:
        w = csv.writer(f)
        w.writerow(["Vendedor","País","Artista","Álbum","Precio","Condición","Link"])
        for seller, items in results:
            for it in items:
                w.writerow([seller, it["country"], it["artist"], it["album"],
                    f"{it['price']:.2f}", it["condition"],
                    f"discogs.com/sell/item/{it['listing_id']}"])
    print("\nExportado a vendedores.csv")

if __name__ == "__main__":
    main()
