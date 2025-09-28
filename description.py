import pandas as pd
import aiohttp
import asyncio
import time
from aiohttp import ClientSession, ClientTimeout
from asyncio import Semaphore
import re
import cohere
import os

# === CONFIG ===
INPUT_FILE = "checkpoint_books.csv"
OUTPUT_FILE = "AU_Library_Books_Final.csv"
CHECKPOINT_FILE = "checkpoint_mixed.csv"
CONCURRENCY_LIMIT = 50
CHECKPOINT_INTERVAL = 10000

# === GLOBAL COHERE QUOTA TRACKER ===
COHERE_CALLS = 0
COHERE_LIMIT = 900  # keep under trial limit (1000/month), adjust if you upgrade

# === API KEYS ===
GOOGLE_BOOKS_KEY = "AIzaSyBsV93nhQxaf1c0VfF07Ip3om0QVA4CEAE"
COHERE_KEY = os.getenv("COHERE_KEY", "B1rYfPjbi8eRUYRCtvpyE2LKT5qcLoG9hq40NwVP")

co = cohere.Client(COHERE_KEY)

GOOGLE_BOOKS_API = f"https://www.googleapis.com/books/v1/volumes?q=isbn:{{}}&key={GOOGLE_BOOKS_KEY}"
OPEN_LIBRARY_BOOKS_API = "https://openlibrary.org/api/books?bibkeys=ISBN:{}&jscmd=data&format=json"
OPEN_LIBRARY_COVERS_API = "https://covers.openlibrary.org/b/isbn/{}-M.jpg?default=false"

# === TEXT CLEANUP ===
def clean_text(text: str) -> str:
    if not text:
        return text
    text = re.sub(r"\s+", " ", text).strip()
    return text

# === COHERE CHAT API ===
# === COHERE CHAT API ===
def generate_cohere_description(title: str, genre: str) -> str:
    """Generate description using Cohere Chat API with safe fallback"""
    global COHERE_CALLS
    if COHERE_CALLS >= COHERE_LIMIT:
        return None  # skip if quota reached
    try:
        if not title or pd.isna(title):
            title = "Untitled Book"
        else:
            title = str(title).strip()

        if not genre or pd.isna(genre):
            genre = "General"
        else:
            genre = str(genre).strip()

        prompt = (
            f"Provide a concise, spoiler-free summary of a book titled '{title}' "
            f"in the genre '{genre}'. The summary should be 2–3 sentences, written in a neutral, academic tone, "
            f"and suitable for inclusion in a university library catalog."
        )

        time.sleep(6)

        resp = co.chat(
            model="command-r-08-2024",
            message=prompt,
            temperature=0.7,
        )

        if hasattr(resp, "text") and resp.text:
            COHERE_CALLS += 1
            return clean_text(resp.text)

    except Exception as e:
        print(f"⚠️ Cohere Chat API error for {title}: {e}")
    return None


# === FALLBACK DESCRIPTION HANDLER ===
def generate_cohere_description(title: str, genre: str) -> str:
    """Generate description using Cohere Chat API with safe fallback"""
    global COHERE_CALLS
    global COHERE_DISABLED

    if COHERE_DISABLED or COHERE_CALLS >= COHERE_LIMIT:
        return generate_fallback_description(title, genre)  # skip if quota reached or disabled

    try:
        if not title or pd.isna(title):
            title = "Untitled Book"
        else:
            title = str(title).strip()

        if not genre or pd.isna(genre):
            genre = "General"
        else:
            genre = str(genre).strip()

        prompt = (
            f"Provide a concise, spoiler-free summary of a book titled '{title}' "
            f"in the genre '{genre}'. The summary should be 2–3 sentences, written in a neutral, academic tone, "
            f"and suitable for inclusion in a university library catalog."
        )

        time.sleep(6)  # to respect rate limits

        resp = co.chat(
            model="command-r-08-2024",
            message=prompt,
            temperature=0.7,
        )

        if hasattr(resp, "text") and resp.text:
            COHERE_CALLS += 1
            return clean_text(resp.text)

    except Exception as e:
        err_str = str(e).lower()
        if "429" in err_str or "limit" in err_str:
            print("🚫 Cohere quota exceeded — disabling Cohere for the rest of this run.")
            COHERE_DISABLED = True
            return generate_fallback_description(title, genre)
        else:
            print(f"⚠️ Cohere Chat API error for {title}: {e}")
    return None

# === PURE FALLBACK (Template Summary) ===
def generate_fallback_description(title: str, genre: str) -> str:
    """Generate a simple template-based description when APIs fail"""
    if not title or pd.isna(title):
        title = "Untitled Book"
    else:
        title = str(title).strip()

    if not genre or pd.isna(genre):
        genre = "General"
    else:
        genre = str(genre).strip()

    return (
        f"'{title}' is a work in the {genre} genre. "
        f"This book provides insights and ideas relevant to its field, "
        f"and is a valuable addition to academic and general readers alike."
    )

# === GOOGLE BOOKS ===
async def fetch_google(session: ClientSession, isbn: str, title: str, genre: str):
    url = GOOGLE_BOOKS_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=15)) as resp:
            if resp.status == 200:
                data = await resp.json()
                if "items" in data:
                    book = data["items"][0]["volumeInfo"]
                    return {
                        "description": book.get("description"),
                        "cover_image_url": book.get("imageLinks", {}).get("thumbnail"),
                        "genre": ", ".join(book.get("categories", [])) if "categories" in book else genre,
                        "rating": book.get("averageRating"),
                        "author": ", ".join(book.get("authors", [])) if "authors" in book else None,
                    }
    except:
        pass
    return None

# === OPEN LIBRARY BOOKS API ===
async def fetch_openlibrary_books(session: ClientSession, isbn: str, title: str, genre: str):
    url = OPEN_LIBRARY_BOOKS_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=15)) as resp:
            if resp.status == 200:
                data = await resp.json()
                key = f"ISBN:{isbn}"
                if key in data:
                    book = data[key]
                    desc = book.get("description")
                    if not isinstance(desc, str):
                        desc = None
                    return {
                        "description": desc,
                        "cover_image_url": book.get("cover", {}).get("medium"),
                        "genre": ", ".join(
                            [s["name"] if isinstance(s, dict) else str(s) for s in book.get("subjects", [])]
                        ) if "subjects" in book else genre,
                        "author": ", ".join([a["name"] for a in book.get("authors", [])]) if "authors" in book else None,
                        "rating": None,
                    }
    except:
        pass
    return None

# === OPEN LIBRARY COVERS API ===
async def fetch_openlibrary_cover(session: ClientSession, isbn: str, title: str, genre: str):
    url = OPEN_LIBRARY_COVERS_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                return {
                    "cover_image_url": url,
                    "description": None,
                }
    except:
        pass
    return None

# === COMBINED FETCH ===
async def fetch_book_data(session: ClientSession, row: pd.Series, semaphore: Semaphore):
    isbn = row.get("isbn")
    title = row.get("title") or "Untitled Book"
    genre = row.get("genre") or "General"

    async with semaphore:
        # 1. Try Open Library
        ol_data = await fetch_openlibrary_books(session, isbn, title, genre)
        if ol_data:
            if not ol_data.get("cover_image_url"):
                cover_data = await fetch_openlibrary_cover(session, isbn, title, genre)
                if cover_data:
                    ol_data["cover_image_url"] = cover_data["cover_image_url"]
            if ol_data.get("description"):
                return ol_data

        # 2. Covers only
        cover_data = await fetch_openlibrary_cover(session, isbn, title, genre)
        if cover_data:
            if cover_data.get("description") is not None:
                return cover_data

        # 3. Google Books
        google_data = await fetch_google(session, isbn, title, genre)
        if google_data:
            if google_data.get("description"):
                return google_data

        # 4. Pure fallback with Cohere
        return {"description": generate_fallback_description(title, genre)}

# === PROCESS BATCH ===
async def process_books(df: pd.DataFrame, start_idx: int, end_idx: int):
    semaphore = Semaphore(CONCURRENCY_LIMIT)
    async with aiohttp.ClientSession() as session:
        tasks = []
        for i in range(start_idx, end_idx):
            if i >= len(df):
                break
            row = df.iloc[i]
            isbn = row.get("isbn")

            if pd.isna(isbn) or isbn in ["", "nan", None]:
                continue

            if pd.isna(row.get("description")) or row.get("description") in ["", "nan", None]:
                tasks.append((i, asyncio.create_task(fetch_book_data(session, row, semaphore))))
            

        results = []
        for idx, task in tasks:
            result = await task
            results.append((idx, result))
            if (idx - start_idx) % 100 == 0 and (idx - start_idx) != 0:
                print(f"   ... processed {idx - start_idx} rows in this batch")

        for i, result in results:
            if result:
                for key, value in result.items():
                    if value and (pd.isna(df.at[i, key]) or df.at[i, key] in ["", "nan", None]):
                        df.at[i, key] = value
        print(f"✅ Finished batch {start_idx} → {end_idx-1}")
        return df

# === MAIN ===
def enrich_books():
    df = pd.read_csv(INPUT_FILE, dtype=str)
    print(f"📚 Loaded {len(df)} rows from {INPUT_FILE}")

    for col in ["description", "cover_image_url", "genre", "rating", "author"]:
        if col not in df.columns:
            df[col] = None

    start_time = time.time()

    for start_idx in range(0, len(df), CHECKPOINT_INTERVAL):
        end_idx = min(start_idx + CHECKPOINT_INTERVAL, len(df))
        print(f"🔄 Processing rows {start_idx} → {end_idx-1}")
        df = asyncio.run(process_books(df, start_idx, end_idx))
        df.to_csv(CHECKPOINT_FILE, index=False, quoting=1)
        print(f"💾 Checkpoint saved at row {end_idx}")

    df.to_csv(OUTPUT_FILE, index=False, quoting=1)

    runtime = time.time() - start_time
    print(f"\n✅ Final file saved: {OUTPUT_FILE}")
    print(f"⏱️ Total runtime: {runtime/60:.2f} minutes")

if __name__ == "__main__":
    enrich_books()