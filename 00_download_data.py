import os
import requests
from tqdm import tqdm

# رقم الداتا على موقع Zenodo
RECORD_ID = "16980643"
API_URL = f"https://zenodo.org/api/records/{RECORD_ID}"

# مسار الحفظ بره فولدر الكود عشان ما يترفعش على GitHub
OUTPUT_DIR = os.path.join("..", "onboardeu_dataset")
os.makedirs(OUTPUT_DIR, exist_ok=True)


def download_all_files():
    print("جاري جلب قائمة الملفات من Zenodo...")
    resp = requests.get(API_URL, timeout=30)
    resp.raise_for_status()
    files = resp.json().get("files", [])

    # ترتيب الملفات من الأصغر للأكبر عشان تبدئي شغل بأسرع وقت
    files.sort(key=lambda x: x["size"])
    h5_count = sum(1 for x in files if x["key"].endswith(".h5"))
    total_gb = sum(x["size"] for x in files) / 1e9
    print(
        f"تم العثور على {len(files)} ملف ({h5_count} ملف .h5 + ملفات الـ metadata، "
        f"الإجمالي ~{total_gb:.1f} GB).\n"
    )

    for idx, f in enumerate(files, start=1):
        filename = f["key"]
        total_size = f["size"]
        download_url = f["links"]["self"]
        file_path = os.path.join(OUTPUT_DIR, filename)

        existing_size = os.path.getsize(file_path) if os.path.exists(file_path) else 0

        if existing_size == total_size:
            print(f"[{idx}/{len(files)}] موجود بالكامل: {filename}")
            continue

        headers = {}
        mode = "wb"
        if existing_size > 0:
            headers["Range"] = f"bytes={existing_size}-"
            mode = "ab"
            print(f"[{idx}/{len(files)}] استكمال تحميل: {filename}")
        else:
            print(f"[{idx}/{len(files)}] بدء تحميل: {filename}")

        with requests.get(
            download_url, headers=headers, stream=True, timeout=60
        ) as r:
            r.raise_for_status()
            # لو السيرفر مابيدعمش الاستكمال في اللحظة دي ابدأ الملف من أوله
            if r.status_code == 200 and existing_size > 0:
                existing_size = 0
                mode = "wb"

            with open(file_path, mode) as out_file, tqdm(
                total=total_size,
                initial=existing_size,
                unit="B",
                unit_scale=True,
                unit_divisor=1024,
                desc=filename[:25],
            ) as pbar:
                for chunk in r.iter_content(chunk_size=1024 * 1024):  # 1MB chunk
                    if chunk:
                        out_file.write(chunk)
                        pbar.update(len(chunk))

    print("\nتم تحميل جميع الملفات بنجاح في فولدر onboardeu_dataset!")


if __name__ == "__main__":
    download_all_files()