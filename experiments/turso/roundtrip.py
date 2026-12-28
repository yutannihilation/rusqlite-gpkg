"""Round trip of a GeoPackage through Turso. See README.md.

    python -m venv venv && ./venv/bin/pip install pyturso==0.8.4
    ./venv/bin/python roundtrip.py

1. import: rewrite the R-tree rows of sqlite_master as views (no SQLite)
2. serve:  Turso drops the R-tree triggers and the views, and writes features
3. export: Turso recreates the shadow tables, placeholder views and triggers;
           the views are rewritten as R-tree virtual tables (no SQLite)
4. verify: SQLite checks the result (integrity_check, rtreecheck, triggers)
"""

import os
import shutil
import sqlite3
import struct
import tempfile

import turso

from schema_patch import SchemaFile

HERE = os.path.dirname(os.path.abspath(__file__))
ORIG = os.path.join(HERE, "..", "..", "src", "test", "test_generated.gpkg")
W = os.path.join(tempfile.mkdtemp(prefix="turso-gpkg-"), "work.gpkg")
shutil.copy(ORIG, W)
print("working copy:", W)

# ---- import: flip every rtree row to a view --------------------------------
f=SchemaFile(W)
rtrees={r[1]: r[4] for _,_,r in f.rows() if r and r[0]=='table' and r[3]==0 and 'USING rtree' in r[4]}
for name in rtrees: f.replace(name,'view',f'CREATE VIEW "{name}" AS SELECT 1','table')
f.save()
s=sqlite3.connect(W); print('sqlite after import flip:', s.execute('pragma integrity_check').fetchall(), s.execute("select type,name from sqlite_master where name in (%s)"%','.join('?'*len(rtrees)),list(rtrees)).fetchall()); s.close()

# ---- serve with Turso -------------------------------------------------------
c=turso.connect(W)
def t(sql, *a, show=True):
    try:
        r=c.execute(sql,*a).fetchall(); c.commit()
        if show: print('OK  ', sql[:100], '->', str(r)[:160])
        return r
    except Exception as e:
        print('ERR ', sql[:100], '->', type(e).__name__, str(e)[:300]); return None
t("select count(*) from sqlite_master")
t("select count(*) from lines"); t("select count(*) from polygons")
triggers=t("select name, sql from sqlite_master where type='trigger' and name like 'rtree_%'", show=False)
print(len(triggers),'rtree triggers visible')
# bboxes straight from the old leaf nodes
for nodeno,data in t("select nodeno,data from rtree_points_geom_node", show=False):
    depth,n=struct.unpack('>HH',data[:4])
    print(' node',nodeno,'depth',depth,[struct.unpack('>q4f',data[4+24*i:28+24*i]) for i in range(n)])
for name,_ in triggers: t(f'drop trigger "{name}"', show=False)
for name in rtrees: t(f'drop view "{name}"')
t("select count(*) from sqlite_master where name like 'rtree_%'")
# write while serving: no rtree, no triggers
geom=t("select geom from points where id=1",show=False)[0][0]
newgeom=geom[:-16]+struct.pack('<2d',100.0,50.0)
t("insert into points(geom,name) values(?, 'added-by-turso')",(newgeom,))
t("delete from points where id=2")
t("select id,name from points")
t("select feature_count from gpkg_ogr_contents where table_name='points'")

# ---- export -----------------------------------------------------------------
def f32(x,up):
    v=struct.unpack('f',struct.pack('f',x))[0]
    if (up and v<x) or (not up and v>x):
        b=struct.unpack('I',struct.pack('f',v))[0]; b+= 1 if (v>0)==up else -1
        v=struct.unpack('f',struct.pack('I',b))[0]
    return v
# points was modified: drop and recreate its shadow tables, write one packed leaf
r='rtree_points_geom'
for suf in ('node','parent','rowid'): t(f'drop table "{r}_{suf}"',show=False)
t(f'CREATE TABLE "{r}_rowid"(rowid INTEGER PRIMARY KEY,nodeno)')
t(f'CREATE TABLE "{r}_node"(nodeno INTEGER PRIMARY KEY,data)')
t(f'CREATE TABLE "{r}_parent"(nodeno INTEGER PRIMARY KEY,parentnode)')
rows=t("select id, geom from points",show=False)
node=bytearray(1228); struct.pack_into('>HH',node,0,0,len(rows))
for i,(id_,g) in enumerate(rows):
    x,y=struct.unpack('<2d',g[-16:])
    struct.pack_into('>q4f',node,4+24*i,id_,f32(x,0),f32(x,1),f32(y,0),f32(y,1))
    t(f'insert into "{r}_rowid" values(?,1)',(id_,),show=False)
t(f'insert into "{r}_node" values(1,?)',(bytes(node),))
# lines and polygons were not modified: shadow tables kept as they are
PAD=20
for name,sql in rtrees.items():
    t(f'CREATE VIEW "{name}" AS SELECT \'{"x"*(len(sql)+PAD)}\'', show=False)
ok=0
for name,sql in triggers:
    if t(sql, show=False) is not None: ok+=1
print('triggers recreated:',ok,'of',len(triggers))
t("pragma wal_checkpoint(truncate)")
c.close()
print('wal size after close:', os.path.getsize(W+'-wal') if os.path.exists(W+'-wal') else None)
for x in ('-wal','-shm'):
    if os.path.exists(W+x) and os.path.getsize(W+x)==0: os.remove(W+x)
f=SchemaFile(W)
for name,sql in rtrees.items(): f.replace(name,'table',sql,'view')
f.save(rollback_journal_mode=True)

# ---- verify with SQLite -----------------------------------------------------
s=sqlite3.connect(W)
def env(b):
    if b is None: return None
    x,y=struct.unpack('<2d',b[-16:]); return x,x,y,y   # points only, enough here
s.create_function('ST_IsEmpty',1,lambda b:0)
s.create_function('ST_MinX',1,lambda b:env(b)[0]); s.create_function('ST_MaxX',1,lambda b:env(b)[1])
s.create_function('ST_MinY',1,lambda b:env(b)[2]); s.create_function('ST_MaxY',1,lambda b:env(b)[3])
print('journal_mode', s.execute('pragma journal_mode').fetchall())
print('integrity', s.execute('pragma integrity_check').fetchall())
print('fk', s.execute('pragma foreign_key_check').fetchall())
for name in rtrees: print(name, s.execute('select rtreecheck(?)',(name,)).fetchall(), s.execute(f'select count(*) from "{name}"').fetchall())
print('points rtree', s.execute('select * from rtree_points_geom order by id').fetchall())
print('window query', s.execute('select p.id,p.name from points p join rtree_points_geom r on r.id=p.id where r.minx>=99 and r.maxx<=101').fetchall())
print('triggers', s.execute("select count(*) from sqlite_master where type='trigger' and name like 'rtree_%'").fetchall())
s.execute("insert into points(geom,name) values(?, 'added-by-sqlite')",(newgeom[:-16]+struct.pack('<2d',-10.0,-20.0),))
s.execute("delete from points where name='added-by-turso'"); s.commit()
print('after sqlite writes', s.execute('select id,minx,miny from rtree_points_geom order by id').fetchall(), s.execute("select rtreecheck('rtree_points_geom')").fetchall(), s.execute('pragma integrity_check').fetchall())
