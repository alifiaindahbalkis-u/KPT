
import re
from collections import Counter
from common.config import DATASET_DIR
from worker.main import load_metadata


def main():
    documents = load_metadata()
    global_frequency = Counter()

    total_documents = len(documents)
    processed = 0
    empty = 0
    failed = 0
    total_words = 0

    print("===== PENGUJIAN FREKUENSI KATA GLOBAL =====")
    print("Total dokumen:", total_documents)

    for index, document in enumerate(documents, start=1):
        file_path = DATASET_DIR / document["filename"]

        try:
            with open(
                file_path,
                "r",
                encoding="utf-8",
                errors="replace"
            ) as file:
                content = file.read().lower()

            words = re.findall(r"\b\w+\b", content)

            if not words:
                empty += 1
            else:
                global_frequency.update(words)
                total_words += len(words)
                processed += 1

        except OSError:
            failed += 1

        if index % 1000 == 0:
            print(f"Progress: {index}/{total_documents}")

    print("\n===== HASIL PENGUJIAN =====")
    print("Total dokumen:", total_documents)
    print("Berhasil:", processed)
    print("Kosong:", empty)
    print("Gagal:", failed)
    print("Total seluruh kata:", total_words)
    print("Jumlah kata unik:", len(global_frequency))

    print("\n===== 10 KATA PALING SERING MUNCUL =====")
    for word, frequency in global_frequency.most_common(10):
        print(f"{word}: {frequency}")


if __name__ == "__main__":
    main()
