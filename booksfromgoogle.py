import pandas as pd
import aiohttp
import asyncio
import time

from aiohttp import ClientSession, ClientTimeout
from asyncio import Semaphore

# === CONFIG ===
INPUT_FILE = "AU_Library_Books_Cleaned.csv"
OUTPUT_FILE = "AU_Library_Books_Enriched.csv"
CHECKPOINT_FILE = "checkpoint_books.csv"
CONCURRENCY_LIMIT = 50
CHECKPOINT_INTERVAL = 10000
GOOGLE_BOOKS_API = "https://www.googleapis.com/books/v1/volumes?q=isbn:{}"

# === ASYNC FETCH ===
async def fetch_book_data(session: ClientSession, isbn: str, semaphore: Semaphore):
    url = GOOGLE_BOOKS_API.format(isbn)
    async with semaphore:  # limit concurrent requests
        try:
            async with session.get(url, timeout=ClientTimeout(total=15)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if "items" in data:
                        book = data["items"][0]["volumeInfo"]
                        return {
                            "description": book.get("description"),
                            "cover_image_url": book.get("imageLinks", {}).get("thumbnail"),
                            "genre": ", ".join(book.get("categories", [])) if "categories" in book else None,
                            "rating": book.get("averageRating")
                        }
                return None
        except Exception as e:
            print(f"⚠️ Error fetching ISBN {isbn}: {e}")
            return None

# === PROCESS BATCH ===
async def process_books(df: pd.DataFrame, start_idx: int, end_idx: int):
    semaphore = Semaphore(CONCURRENCY_LIMIT)
    async with aiohttp.ClientSession() as session:
        tasks = []
        for i in range(start_idx, end_idx):
            if i >= len(df):
                break
            row = df.iloc[i]
            isbn = row["isbn"]

            # Only fetch if fields are missing
            if pd.isna(row.get("description")) or pd.isna(row.get("cover_image_url")) \
               or pd.isna(row.get("genre")) or pd.isna(row.get("rating")):
                tasks.append((i, asyncio.create_task(fetch_book_data(session, isbn, semaphore))))
        
        results = []
        for i, task in tasks:
            result = await task
            results.append((i, result))
        
        # Update dataframe with results
        for i, result in results:
            if result:
                for key, value in result.items():
                    if pd.isna(df.at[i, key]) or df.at[i, key] in [None, "", "nan"]:
                        df.at[i, key] = value
        return df

# === MAIN ===
def enrich_books():
    # Load data
    df = pd.read_csv(INPUT_FILE, dtype=str)
    print(f"📚 Loaded {len(df)} rows")

    # Ensure required columns exist
    for col in ["description", "cover_image_url", "genre", "rating"]:
        if col not in df.columns:
            df[col] = None

    start_time = time.time()

    # Process in chunks of CHECKPOINT_INTERVAL
    for start_idx in range(0, len(df), CHECKPOINT_INTERVAL):
        end_idx = min(start_idx + CHECKPOINT_INTERVAL, len(df))
        print(f"\n🔄 Processing rows {start_idx} → {end_idx-1}")

        df = asyncio.run(process_books(df, start_idx, end_idx))

        # Save checkpoint
        df.to_csv(CHECKPOINT_FILE, index=False, quoting=1)
        print(f"💾 Checkpoint saved at row {end_idx}")

    # Save final enriched file
    df.to_csv(OUTPUT_FILE, index=False, quoting=1)

    runtime = time.time() - start_time
    print(f"\n✅ Enriched file saved: {OUTPUT_FILE}")
    print(f"⏱️ Total runtime: {runtime/60:.2f} minutes")

if __name__ == "__main__":
    enrich_books()