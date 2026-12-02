
from collections import Counter
from worker.main import load_metadata

def main():
    documents = load_metadata()

    category_counts = Counter(
        document["category"]
        for document in documents
    )

    print("===== PENGUJIAN GROUPING DOKUMEN =====")
    print("Total dokumen:", len(documents))
    print("Total kategori:", len(category_counts))

    print("\n===== JUMLAH DOKUMEN PER KATEGORI =====")

    for category, count in sorted(category_counts.items()):
        print(f"{category}: {count} dokumen")

    print("\nTotal dokumen dalam seluruh kategori:",
          sum(category_counts.values()))

if __name__ == "__main__":
    main()
