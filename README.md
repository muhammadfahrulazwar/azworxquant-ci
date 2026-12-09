# azworxquant-ci

This repository candidate is a reviewed snapshot for standard GitHub-hosted CI on synthetic fixtures. Test results apply to the exported snapshot. The private development repository has its own history and verification.

Public visibility would allow viewing under the hosting platform's terms. The owner has not granted an open-source license or general redistribution permission for the original AzworxQuant code and fixtures. See [third-party notices and terms](THIRD_PARTY.md) for components under their own licenses.

The test workflow targets Ubuntu and Windows with Python 3.12 and 3.13. It covers the offline foundation, mandatory browser verification, lockfile integrity, dependency advisories, and synthetic reference-engine and analytics parity. The archive contains no native engine wheel, browser executable, model weights, live credentials, market captures, or private research artifacts. Historical admission remains gated. Mission 27B real-provider acceptance remains pending.

```sh
python -m azworxquant doctor
python tools/check_ci_snapshot.py
python -m unittest discover -s tests -v
```

See the [checks before publication](PUBLIC_RELEASE_CHECKLIST.md) and [security scope](SECURITY.md).
