"""What Turso does with a GeoPackage whose R-trees are left as they are.

    ./venv/bin/python probe.py

With Turso 0.8.4, it opens the file without an error but stops loading the
schema at the first R-tree row: the shadow tables, the R-tree triggers and
everything after them in sqlite_master are invisible. See README.md.
"""

import os
import shutil
import sqlite3
import tempfile

import turso

HERE = os.path.dirname(os.path.abspath(__file__))
ORIG = os.path.join(HERE, "..", "..", "src", "test", "test_generated.gpkg")
W = os.path.join(tempfile.mkdtemp(prefix="turso-gpkg-"), "base.gpkg")
shutil.copy(ORIG, W)
c = turso.connect(W)
def t(sql, *a):
    try:
        r=c.execute(sql,*a).fetchall(); c.commit(); print('OK  ', sql[:90], '->', str(r)[:150])
    except Exception as e: print('ERR ', sql[:90], '->', type(e).__name__, str(e)[:200])
t("select sqlite_version()")
t("pragma journal_mode")
t("select type,name,rootpage from sqlite_master where name like 'rtree_points%' and type='table'")
t("select count(*) from sqlite_master")
t("select * from rtree_points_geom")
t("select nodeno, length(data) from rtree_points_geom_node")
t("select * from points limit 1")
t("pragma table_info(points)")
t("delete from points where id = (select max(id) from points)")
t("drop trigger rtree_points_geom_delete")
t("drop table rtree_points_geom")
t("select count(*) from lines")
t("create table zzz(a)")
t("pragma integrity_check")
c.close()
s=sqlite3.connect(W); print(s.execute('pragma integrity_check').fetchall(), s.execute('pragma journal_mode').fetchall())
print(open(W,'rb').read(20)[18:20])
