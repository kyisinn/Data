import pandas as pd
import aiohttp
import asyncio
import time
from aiohttp import ClientSession, ClientTimeout
from asyncio import Semaphore

# === CONFIG ===
INPUT_FILE = "AU_Library_Books_Final.csv"
OUTPUT_FILE = "AU_Library_Books_Finalv2.csv"
CHECKPOINT_FILE = "checkpoint_desc.csv"
CONCURRENCY_LIMIT = 50
CHECKPOINT_INTERVAL = 10000

# === API KEYS ===
GOOGLE_BOOKS_KEY = "AIzaSyBsV93nhQxaf1c0VfF07Ip3om0QVA4CEAE"
GOOGLE_BOOKS_API = f"https://www.googleapis.com/books/v1/volumes?q=isbn:{{}}&key={GOOGLE_BOOKS_KEY}"
OPEN_LIBRARY_BOOKS_API = "https://openlibrary.org/api/books?bibkeys=ISBN:{}&jscmd=data&format=json"


# === GOOGLE BOOKS ===
async def fetch_google(session: ClientSession, isbn: str):
    url = GOOGLE_BOOKS_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=15)) as resp:
            if resp.status == 200:
                data = await resp.json()
                if "items" in data:
                    book = data["items"][0]["volumeInfo"]
                    return {"description": book.get("description")}
    except Exception as e:
        print(f"⚠️ Google fetch error for {isbn}: {e}")
    return None


# === OPEN LIBRARY BOOKS API ===
async def fetch_openlibrary_books(session: ClientSession, isbn: str):
    url = OPEN_LIBRARY_BOOKS_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=15)) as resp:
            if resp.status == 200:
                data = await resp.json()
                key = f"ISBN:{isbn}"
                if key in data:
                    book = data[key]
                    desc = book.get("description")
                    if isinstance(desc, str):
                        return {"description": desc}
                    elif isinstance(desc, dict):
                        return {"description": desc.get("value")}
    except Exception as e:
        print(f"⚠️ OpenLibrary fetch error for {isbn}: {e}")
    return None


# === COMBINED FETCH (OpenLibrary → Google fallback) ===
async def fetch_book_data(session: ClientSession, isbn: str, semaphore: Semaphore):
    async with semaphore:
        ol_data = await fetch_openlibrary_books(session, isbn)
        if ol_data and ol_data.get("description"):
            return ol_data
        return await fetch_google(session, isbn)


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
            if pd.isna(row.get("description")):
                tasks.append((i, asyncio.create_task(fetch_book_data(session, isbn, semaphore))))

        results = []
        for i, task in tasks:
            result = await task
            results.append((i, result))

        for i, result in results:
            if result and "description" in result:
                value = result["description"]
                if value and (pd.isna(df.at[i, "description"]) or df.at[i, "description"] in ["", "nan", None]):
                    df.at[i, "description"] = value
        return df


# === MAIN ===
def enrich_books():
    df = pd.read_csv(INPUT_FILE, dtype=str)
    print(f"📚 Loaded {len(df)} rows from {INPUT_FILE}")

    if "description" not in df.columns:
        df["description"] = None

    start_time = time.time()
    print("\n================ SINGLE PASS (NO LOOP) ================\n")

    for start_idx in range(0, len(df), CHECKPOINT_INTERVAL):
        end_idx = min(start_idx + CHECKPOINT_INTERVAL, len(df))
        print(f"\n🔄 Processing rows {start_idx} → {end_idx - 1}")

        df = asyncio.run(process_books(df, start_idx, end_idx))

        # Save checkpoint periodically
        df.to_csv(CHECKPOINT_FILE, index=False, quoting=1)
        print(f"💾 Checkpoint saved at row {end_idx}")

    # Save final result
    df.to_csv(OUTPUT_FILE, index=False, quoting=1)
    runtime = time.time() - start_time
    print(f"\n✅ Final file saved: {OUTPUT_FILE}")
    print(f"⏱️ Total runtime: {runtime / 60:.2f} minutes")


if __name__ == "__main__":
    enrich_books()