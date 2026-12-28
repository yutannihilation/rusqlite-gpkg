"""Rewrite one row of sqlite_master in place, without SQLite.

The new record must not be larger than the old one, so only the one leaf page
that holds the row is rewritten; the b-tree structure is untouched.
"""

import struct


def read_varint(buf, pos):
    v = 0
    for i in range(8):
        b = buf[pos + i]
        v = (v << 7) | (b & 0x7F)
        if not b & 0x80:
            return v, pos + i + 1
    return (v << 8) | buf[pos + 8], pos + 9


def write_varint(v):
    if v < 0x80:
        return bytes([v])
    out = [v & 0x7F]
    v >>= 7
    while v:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    assert len(out) <= 8
    return bytes(reversed(out))


def encode_schema_record(type_, name, tbl_name, sql):
    """A sqlite_master record with rootpage = 0."""
    texts = [s.encode() for s in (type_, name, tbl_name)]
    sql = sql.encode()
    serials = [13 + 2 * len(t) for t in texts] + [8, 13 + 2 * len(sql)]
    header = b"".join(write_varint(s) for s in serials)
    header = write_varint(len(header) + 1) + header
    assert len(header) < 0x80
    return header + b"".join(texts) + sql


def decode_record(payload):
    hsize, pos = read_varint(payload, 0)
    serials = []
    while pos < hsize:
        s, pos = read_varint(payload, pos)
        serials.append(s)
    out = []
    for s in serials:
        if s == 0:
            out.append(None)
        elif s in (8, 9):
            out.append(s - 8)
        elif 1 <= s <= 6:
            n = (1, 2, 3, 4, 6, 8)[s - 1]
            out.append(int.from_bytes(payload[pos : pos + n], "big", signed=True))
            pos += n
        elif s >= 13 and s % 2:
            n = (s - 13) // 2
            out.append(payload[pos : pos + n].decode())
            pos += n
        else:
            raise ValueError(f"unexpected serial type {s}")
    return out


class SchemaFile:
    def __init__(self, path):
        self.path = path
        with open(path, "rb") as f:
            self.data = bytearray(f.read())
        d = self.data
        assert d[:16] == b"SQLite format 3\0"
        self.page_size = struct.unpack(">H", d[16:18])[0]
        if self.page_size == 1:
            self.page_size = 65536
        self.usable = self.page_size - d[20]
        assert struct.unpack(">I", d[56:60])[0] == 1, "UTF-8 only"

    def page(self, n):
        return (n - 1) * self.page_size

    def leaf_cell_size(self, base, off):
        """(total cell size, payload size, payload offset, has overflow)."""
        d = self.data
        psize, p = read_varint(d, base + off)
        _rowid, p = read_varint(d, p)
        x = self.usable - 35
        if psize <= x:
            local, overflow = psize, False
        else:
            m = ((self.usable - 12) * 32 // 255) - 23
            k = m + (psize - m) % (self.usable - 4)
            local, overflow = (k if k <= x else m), True
        end = p + local + (4 if overflow else 0)
        return end - (base + off), psize, p - base, overflow

    def leaves(self, pgno=1):
        """Yield the page numbers of the leaf pages of sqlite_master."""
        d = self.data
        base = self.page(pgno)
        h = base + (100 if pgno == 1 else 0)
        kind = d[h]
        if kind == 0x0D:
            yield pgno
            return
        assert kind == 0x05
        ncells = struct.unpack(">H", d[h + 3 : h + 5])[0]
        for i in range(ncells):
            off = struct.unpack(">H", d[h + 12 + 2 * i : h + 14 + 2 * i])[0]
            yield from self.leaves(struct.unpack(">I", d[base + off : base + off + 4])[0])
        yield from self.leaves(struct.unpack(">I", d[h + 8 : h + 12])[0])

    def rows(self):
        """Yield (leaf page, cell index, [type, name, tbl_name, rootpage, sql])."""
        d = self.data
        for pgno in self.leaves():
            base = self.page(pgno)
            h = base + (100 if pgno == 1 else 0)
            ncells = struct.unpack(">H", d[h + 3 : h + 5])[0]
            for i in range(ncells):
                off = struct.unpack(">H", d[h + 8 + 2 * i : h + 10 + 2 * i])[0]
                _size, psize, poff, overflow = self.leaf_cell_size(base, off)
                if overflow:
                    yield pgno, i, None
                else:
                    yield pgno, i, decode_record(d[base + poff : base + poff + psize])

    def replace(self, name, new_type, new_sql, expect_type):
        """Replace the row `name` (rootpage 0) with a row of `new_type`."""
        hits = [
            (pg, i, r)
            for pg, i, r in self.rows()
            if r and r[1] == name and r[0] == expect_type and r[3] == 0
        ]
        assert len(hits) == 1, (name, hits)
        pgno, index, old = hits[0]
        d = self.data
        base = self.page(pgno)
        h = base + (100 if pgno == 1 else 0)
        ncells = struct.unpack(">H", d[h + 3 : h + 5])[0]

        cells = []
        for i in range(ncells):
            off = struct.unpack(">H", d[h + 8 + 2 * i : h + 10 + 2 * i])[0]
            size, psize, poff, _ = self.leaf_cell_size(base, off)
            cell = bytes(d[base + off : base + off + size])
            if i == index:
                _, p = read_varint(cell, 0)
                rowid, _ = read_varint(cell, p)
                record = encode_schema_record(new_type, name, old[2], new_sql)
                assert len(record) <= psize, "the new row must not be larger"
                cell = write_varint(len(record)) + write_varint(rowid) + record
            cells.append(cell)

        # Lay the cells out again from the end of the page.
        ptr_end = h + 8 + 2 * ncells
        end = base + self.usable
        d[ptr_end:end] = bytes(end - ptr_end)
        pos = end
        for i, cell in enumerate(cells):
            pos -= len(cell)
            # A cell is at least 4 bytes; ours are far larger.
            d[pos : pos + len(cell)] = cell
            struct.pack_into(">H", d, h + 8 + 2 * i, pos - base)
        assert pos >= ptr_end
        struct.pack_into(">H", d, h + 1, 0)  # no freeblocks
        struct.pack_into(">H", d, h + 5, (pos - base) & 0xFFFF)
        d[h + 7] = 0  # no fragmented bytes
        return old

    def save(self, rollback_journal_mode=False):
        d = self.data
        counter = struct.unpack(">I", d[24:28])[0] + 1
        struct.pack_into(">I", d, 24, counter)  # file change counter
        struct.pack_into(">I", d, 92, counter)  # version-valid-for
        struct.pack_into(">I", d, 40, struct.unpack(">I", d[40:44])[0] + 1)  # schema cookie
        if rollback_journal_mode:
            d[18] = d[19] = 1
        with open(self.path, "wb") as f:
            f.write(d)
