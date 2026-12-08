"""Print versions and declared licenses of the Python dependencies (publication audit)."""
from importlib.metadata import PackageNotFoundError, metadata, version

PKGS = ["kafka-python", "pymongo", "requests", "scikit-learn", "numpy", "scipy", "joblib",
        "threadpoolctl", "matplotlib", "pytest"]

for p in PKGS:
    try:
        m = metadata(p)
    except PackageNotFoundError:
        print(f"{p:15} not installed")
        continue
    lic = m.get("License-Expression") or ""
    if not lic:
        lic = "; ".join(c.split("::")[-1].strip() for c in (m.get_all("Classifier") or []) if c.startswith("License"))
    if not lic:
        lic = (m.get("License") or "").splitlines()[0][:50] if m.get("License") else "?"
    print(f"{p:15} {version(p):10} {lic}")
