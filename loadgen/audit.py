"""Check every acknowledged answer is in the database.  python -m loadgen.audit exam.db results/*.ledger.json"""
import json
import sqlite3
import sys


def audit(db, ledgers):
    c = sqlite3.connect(db)
    saves = {(s, q): [qid, ans] for s, q, qid, ans in
             c.execute("SELECT student_id, seq, qid, answer FROM saves")}
    subs = dict(c.execute("SELECT student_id, seq FROM submits"))
    dups = c.execute("SELECT COUNT(*) FROM (SELECT 1 FROM saves GROUP BY student_id, seq "
                     "HAVING COUNT(*)>1)").fetchone()[0]
    c.close()
    r = {"acked_saves": 0, "lost_saves": 0, "acked_submits": 0, "lost_submits": 0, "duplicates": dups}
    for path in ledgers:
        with open(path) as f:
            for sid, led in json.load(f).items():
                for seq, val in led["saves"].items():
                    r["acked_saves"] += 1
                    r["lost_saves"] += saves.get((sid, int(seq))) != val
                if led["submit"] is not None:
                    r["acked_submits"] += 1
                    r["lost_submits"] += subs.get(sid) != led["submit"]
    return r


if __name__ == "__main__":
    res = audit(sys.argv[1], sys.argv[2:])
    print(json.dumps(res))
    sys.exit(1 if res["lost_saves"] or res["lost_submits"] or res["duplicates"] else 0)
