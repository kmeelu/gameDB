# AGENTS.md

## Cursor Cloud specific instructions

### Overview

**gameDB** is a Python-based NBA game data store that fetches player shot chart and movement data from the `stats.nba.com` API, stores it in MongoDB, and provides a Jupyter notebook (`Sandbox.ipynb`) for analysis and visualization.

### Services

| Service | How to start | Port |
|---------|-------------|------|
| MongoDB | `mongod --dbpath /data/db &` | 27017 |
| Jupyter Notebook | `jupyter notebook --ip=0.0.0.0 --port=8888 --no-browser --NotebookApp.token='' --NotebookApp.password=''` | 8888 |

### Key caveats

- **Python 2 syntax**: `createDB.py` and parts of `Sandbox.ipynb` use Python 2 `print` statement syntax (`print 'text'`). These cells will not run under Python 3 without modification.
- **stats.nba.com API**: The API endpoints used in `createDB.py` and `Sandbox.ipynb` target 2014-era NBA data and may be rate-limited, deprecated, or unavailable. Use the pre-built MongoDB dump instead.
- **MongoDB dump**: Restore with `tar xzf dump.tar.gz && mongorestore dump/` — this populates the `NBA` database with 465 documents in the `BKN_PHI_14_11_26` collection (GAMEID: 0021400213, BKN at PHI, 2014/11/26).
- **No requirements.txt**: Dependencies must be installed manually: `pip install pymongo requests pandas numpy matplotlib seaborn scikit-learn jupyter`.
- **No linter or test framework** is configured in this repository.

### Running the data pipeline

The recommended workflow is to restore the MongoDB dump (see README) rather than running `createDB.py`, since the NBA API endpoints may no longer work.

### Querying the data

```python
from pymongo import MongoClient
client = MongoClient('localhost', 27017)
db = client.NBA
collection = db.BKN_PHI_14_11_26
print(collection.count_documents({}))  # 465
```
