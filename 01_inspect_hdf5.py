import glob
import os
import h5py
import pandas as pd

# مسار فولدر الداتا اللي بره المشروع
DATA_DIR = os.path.join("..", "onboardeu_dataset")

# 1. قراءة ملف الملخص العام لكل الـ 25 ملف
overview_path = os.path.join(DATA_DIR, "dataset_overview.csv")
if os.path.exists(overview_path):
    print("=== Dataset Overview (25 Files Summary) ===")
    df_overview = pd.read_csv(overview_path)
    print(df_overview.to_string())
    print(f"\nTotal files listed in overview: {len(df_overview)}\n")

# 2. البحث عن أول ملف .h5 اكتمل تحميله لفحص هيكله والأعمدة اللي جواه
h5_files = sorted(glob.glob(os.path.join(DATA_DIR, "*.h5")))
sample_file = None

for f_path in h5_files:
    try:
        # بنجرب نفتح الملف للتأكد إنه خلص تحميل ومش معطوب
        with h5py.File(f_path, "r") as test_f:
            sample_file = f_path
            break
    except OSError:
        # لو الملف لسه بيتحمل في الخلفية هنتخطاه ونشوف اللي بعده
        continue

if not sample_file:
    print("No completed .h5 file found yet. Wait a minute and run again.")
else:
    print("=" * 65)
    print(f"Inspecting File Structure: {os.path.basename(sample_file)}")
    with h5py.File(sample_file, "r") as f:
        # استخراج المجموعات (كل Group بيمثل قطار/عربة)
        groups = list(f.keys())
        print(f"Number of Groups (Vehicles): {len(groups)} -> {groups}")

        if groups:
            first_group = f[groups[0]]
            print(f"\n--- Metadata Attributes for Group ({groups[0]}) ---")
            for k, v in first_group.attrs.items():
                print(f"  {k}: {v}")

            # استخراج الرحلات جوه أول قطار (كل Dataset بيمثل رحلة)
            journeys = list(first_group.keys())
            print(f"\nNumber of Journeys (Datasets) in {groups[0]}: {len(journeys)}")

            if journeys:
                first_journey = first_group[journeys[0]]
                print(f"First Journey Name: {journeys[0]}")
                print(f"Data Shape: {first_journey.shape}")
                print(f"Columns & Data Types (Dtype): {first_journey.dtype}")
                print("\n--- First 5 Rows of Data ---")
                print(pd.DataFrame(first_journey[:5]).to_string())