"""Narrow package security audit v2. No market requests or runtime dependencies."""
import datetime
from email.parser import BytesParser
import hashlib
import importlib.metadata as md
import json
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
from zipfile import ZipFile

PACKAGES = {"duckdb": ("1.4.4", "MIT"), "websockets": ("16.0", "BSD-3-Clause")}
REPOSITORIES = {"duckdb": "duckdb/duckdb-python", "websockets": "python-websockets/websockets"}
ROOT = Path(__file__).resolve().parents[1]
OSV = "https://api.osv.dev/v1/query"
SCANNER = "direct-osv-audit/2"
LICENSE_CLASSIFIERS = {
    "MIT": {"License :: OSI Approved :: MIT License"},
    "BSD-3-Clause": {"License :: OSI Approved :: BSD License"},
}
MAX_WHEEL_BYTES = 40 * 1024 * 1024


def get_json(url, data=None):
    req = Request(url, data=None if data is None else json.dumps(data).encode(),
                  headers={"Content-Type": "application/json", "User-Agent": SCANNER})
    with urlopen(req, timeout=30) as res:
        return json.load(res)


def parse_pins(text):
    pins = {}
    for line in text.replace("\\\n", " ").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        name, sep, version = parts[0].partition("==")
        if not sep or name in pins or name not in PACKAGES or version != PACKAGES[name][0]:
            raise RuntimeError("Unexpected package pin")
        hashes = []
        for value in parts[1:]:
            match = re.fullmatch(r"--hash=sha256:([a-f0-9]{64})", value)
            if not match:
                raise RuntimeError("Unexpected hash pin")
            hashes.append(match[1])
        if not hashes or len(set(hashes)) != len(hashes):
            raise RuntimeError("Missing or duplicate hash")
        pins[name] = set(hashes)
    if set(pins) != set(PACKAGES):
        raise RuntimeError("Package pin coverage incomplete")
    return pins


def verify_license(metadata, expected):
    expression = metadata.get("License-Expression")
    legacy = metadata.get("License")
    classifiers = [x for x in metadata.get_all("Classifier", []) if x.startswith("License ::")]
    if expression is not None and expression.strip() != expected:
        raise RuntimeError("License expression mismatch")
    if legacy is not None and legacy.strip() not in ("", expected, "MIT License" if expected == "MIT" else "BSD 3-Clause License"):
        raise RuntimeError("Legacy license mismatch")
    if any(c not in LICENSE_CLASSIFIERS[expected] for c in classifiers):
        raise RuntimeError("License classifier mismatch")
    # A generic BSD classifier alone cannot establish the three-clause variant.
    explicit = expression == expected or legacy in (expected, "MIT License" if expected == "MIT" else "BSD 3-Clause License")
    if not explicit and not (expected == "MIT" and classifiers):
        raise RuntimeError("Missing explicit license evidence")
    return {"expression": expression, "legacy": legacy, "classifiers": classifiers}


def parse_osv(reply):
    # The official query API represents no findings by {}. Any other shape
    # (including pagination or error payloads) fails closed.
    if not isinstance(reply, dict) or set(reply) - {"vulns"}:
        raise RuntimeError("Unexpected OSV response fields")
    vulns = reply.get("vulns", [])
    if not isinstance(vulns, list):
        raise RuntimeError("Invalid OSV findings")
    result = []
    for v in vulns:
        if not isinstance(v, dict) or not isinstance(v.get("id"), str) or not v["id"].strip():
            raise RuntimeError("Malformed OSV finding")
        aliases, summary = v.get("aliases", []), v.get("summary", "")
        if not isinstance(aliases, list) or any(not isinstance(x, str) for x in aliases) or not isinstance(summary, str):
            raise RuntimeError("Malformed OSV finding metadata")
        result.append({"id": v["id"], "aliases": aliases, "summary": summary})
    return result


def release_files(name, ver, hashes, release):
    if not isinstance(release, dict) or not isinstance(release.get("urls"), list):
        raise RuntimeError("Invalid PyPI release")
    selected = {}
    coverage = set()
    for entry in release["urls"]:
        h = entry.get("digests", {}).get("sha256")
        if h not in hashes:
            continue
        filename = entry["filename"]
        if h in selected or not re.fullmatch(re.escape(name+"-"+ver)+r"-[A-Za-z0-9_.-]+\.whl", filename):
            raise RuntimeError("Duplicate or invalid pinned wheel")
        if entry.get("yanked") is not False or entry.get("packagetype") != "bdist_wheel":
            raise RuntimeError("Yanked or non-wheel artifact")
        tags = filename[:-4].split("-")[-3:]
        if tags == ["py3", "none", "any"] and name == "websockets":
            coverage.add("universal")
        elif tags[0] in ("cp312", "cp313") and tags[1] == tags[0]:
            if tags[2] == "win_amd64":
                platform = "windows"
            elif tags[2].startswith("manylinux") and tags[2].endswith("x86_64"):
                platform = "linux"
            else:
                raise RuntimeError("Unexpected pinned platform")
            coverage.add(tags[0]+"-"+platform)
        else:
            raise RuntimeError("Unexpected pinned ABI")
        url = urlsplit(entry["url"])
        if url.scheme != "https" or url.netloc != "files.pythonhosted.org" or url.path.rsplit("/",1)[-1] != filename:
            raise RuntimeError("Unexpected wheel URL")
        selected[h] = entry
    expected = {"cp312-linux", "cp313-linux", "cp312-windows", "cp313-windows"}
    if name == "websockets":
        expected.add("universal")
    if set(selected) != hashes or coverage != expected or len(selected) != len(expected):
        raise RuntimeError("Pinned wheel coverage mismatch")
    return selected


def download_wheel(directory, entry, h):
    path = directory / entry["filename"]
    if not path.exists():
        with urlopen(Request(entry["url"],headers={"User-Agent": SCANNER}),timeout=60) as res:
            data = res.read(MAX_WHEEL_BYTES+1)
        if len(data)>MAX_WHEEL_BYTES or hashlib.sha256(data).hexdigest()!=h:
            raise RuntimeError("Downloaded wheel integrity failure")
        path.write_bytes(data)
    if hashlib.sha256(path.read_bytes()).hexdigest()!=h:
        raise RuntimeError("Wheel digest mismatch")
    return path


def wheel_license(path, name, ver, expected):
    with ZipFile(path) as z:
        member = name+"-"+ver+".dist-info/METADATA"
        if z.namelist().count(member)!=1 or z.getinfo(member).file_size>1024*1024:
            raise RuntimeError("Unexpected wheel metadata")
        meta = BytesParser().parsebytes(z.read(member))
    if meta.get("Name","").lower()!=name or meta.get("Version")!=ver:
        raise RuntimeError("Wheel metadata identity mismatch")
    return verify_license(meta, expected)


def main():
    directory=Path(sys.argv[1])
    verifier=Path(sys.argv[2])
    pins=parse_pins((ROOT/"requirements-phase02-candidate.txt").read_text())
    components=[]
    findings=[]
    total=0
    for name,(ver,license_id) in PACKAGES.items():
        if md.version(name)!=ver:
            raise RuntimeError("Installed version mismatch")
        installed=verify_license(md.metadata(name),license_id)
        release=get_json("https://pypi.org/pypi/"+name+"/"+ver+"/json")
        files=release_files(name,ver,pins[name],release)
        for h,entry in sorted(files.items()):
            path=download_wheel(directory,entry,h)
            metadata=wheel_license(path,name,ver,license_id)
            subprocess.run([str(verifier),"verify","pypi","--repository",
                            "https://github.com/"+REPOSITORIES[name],str(path)],check=True,timeout=120)
            info={"name":name,"version":ver,"wheel":path.name,"sha256":h,
                  "license_expected":license_id,"license_metadata":metadata,
                  "installed_license_metadata":installed,"pypi_digest_match":True,
                  "attestation_verified":True,"publisher_repository":REPOSITORIES[name]}
            print("WHEEL "+json.dumps(info,sort_keys=True),flush=True)
            total+=1
            components.append({"type":"library","name":name,"version":ver,
                "bom-ref":"sha256:"+h,"purl":"pkg:pypi/"+name+"@"+ver,
                "hashes":[{"alg":"SHA-256","content":h}],
                "licenses":[{"license":{"id":license_id}}],
                "properties":[{"name":"azworxquant:wheel","value":path.name}]})
        vulns=parse_osv(get_json(OSV,{"package":{"name":name,"ecosystem":"PyPI"},"version":ver}))
        findings.extend(vulns)
        print("OSV "+json.dumps({"package":name,"version":ver,"findings":vulns},sort_keys=True),flush=True)
    sbom={"bomFormat":"CycloneDX","specVersion":"1.5","version":1,
          "metadata":{"timestamp":datetime.datetime.now(datetime.timezone.utc).isoformat(),
                      "tools":[{"vendor":"AzworxQuant","name":SCANNER,"version":"2"}]},
          "components":components}
    Path("phase02-sbom.json").write_text(json.dumps(sbom,indent=2),encoding="utf-8")
    print("SBOM "+json.dumps(sbom,sort_keys=True),flush=True)
    print("AUDIT "+json.dumps({"scanner":SCANNER,"database":OSV,"wheel_count":total,
        "timestamp":datetime.datetime.now(datetime.timezone.utc).isoformat(),"finding_count":len(findings)}),flush=True)
    if findings:
        raise SystemExit(1)


if __name__=="__main__":
    main()
