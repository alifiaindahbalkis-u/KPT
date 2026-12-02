
from collections import Counter
from worker.main import load_metadata, process_document, group_documents

print("===== PENGUJIAN SELURUH DATASET =====")

documents = load_metadata()
results = []

search_term = "computer"

for index, document in enumerate(documents, start=1):
    result = process_document(document, search_term)
    results.append(result)

    if index % 1000 == 0:
        print(f"Progress: {index}/{len(documents)}")

# 1. Statistik pemrosesan
success = sum(r["status"] == "success" for r in results)
empty = sum(r["status"] == "empty" for r in results)
failed = sum(r["status"] == "failed" for r in results)

print("\n===== HASIL PEMROSESAN =====")
print("Total dokumen :", len(results))
print("Berhasil      :", success)
print("Kosong        :", empty)
print("Gagal         :", failed)

# 2. Hasil pencarian kata
total_search = sum(r["search_count"] for r in results)

print("\n===== HASIL PENCARIAN =====")
print("Kata dicari   :", search_term)
print("Total ditemukan:", total_search)
print("Dokumen yang mengandung kata:",
      sum(r["search_count"] > 0 for r in results))

# 3. Frekuensi kata keseluruhan
total_frequency = Counter()

for result in results:
    total_frequency.update(result["word_frequency"])

print("\n===== FREKUENSI KATA =====")
print("10 kata teratas:")
for word, count in total_frequency.most_common(10):
    print(f"{word}: {count}")

# 4. Pengelompokan dokumen
groups = group_documents(results)

print("\n===== PENGELOMPOKAN DOKUMEN =====")
for category, filenames in sorted(groups.items()):
    print(f"{category}: {len(filenames)} dokumen")

print("\nTotal kategori:", len(groups))
print("\nPengujian selesai.")
