using Pyrrho.Common;
using Pyrrho.Level3;
using Pyrrho.Level4; 
using Pyrrho.Level5;
using System.ComponentModel.DataAnnotations;
using System.Security.Cryptography;
using System.Text;
using System.Xml;
// Pyrrho Database Engine by Malcolm Crowe at the University of the West of Scotland
// (c) Malcolm Crowe, University of the West of Scotland 2004-2026
//
// This software is without support and no liability for damage consequential to use.
// You can view and test this code
// You may incorporate any part of this code in other software if its origin 
// and authorship is suitably acknowledged.

namespace Pyrrho.Level2
{
    /// <summary>
    /// A Level 2 Record record. (or Update)
    /// Despite the name, these objects are forgotten at the end of the transaction:
    /// The associated TableRow is persistent, and holds the fields and affected tables
    /// until the next update/delete.
    /// Records are constructed within the transaction thread
    /// but can be shared between execution contexts, so are immutable shareable
    /// </summary>
    internal class Record : Physical
    {
        /// <summary>
        /// The defining position of the record
        /// </summary>
        public virtual long defpos { get { return ppos; } }
        public long tabledefpos;
        internal override long TableDefPos => tabledefpos;
        internal CTree<long, bool> extraTables = CTree<long, bool>.Empty;
        /// <summary>
        /// The tree of field ids and values for this record
        /// PColumn.defpos->val: but use Field method instead of fields[] to access
        /// </summary>
		public CTree<long, TypedValue> fields = CTree<long, TypedValue>.Empty;
        /// <summary>
        /// Referential Integrity checking
        /// serialised only for transaction master: to check against conflicting delete/keyUpdate
        /// </summary>
        protected Level _classification = Level.D;
        public virtual Level classification => _classification;
        protected CTree<long, bool> suT = CTree<long, bool>.Empty;
        public long subType = -1L;
        public override long _table => tabledefpos;
        public long node = -1L;
        public long triggeredAction;
        // for Update subclass
        public long _defpos = -1L;
        public long prev = -1L;
        public TableRow? prevrec = null;

        // For transaction validation, we need snapshots of all structures referencing the tablerow
        // remember, for indexes Domain gives the index Key keymap
        public CTree<CTree<int,long>,CTree<long, bool>> inC = CTree<CTree<int,long>, CTree<long, bool>>.Empty;
        public CTree<long, CTree<long, CTree<long, bool>>> siC
            = CTree<long, CTree<long, CTree<long, bool>>>.Empty;
        public override long Dependent(Writer wr, Transaction tr)
        {
            if (defpos != ppos && !Committed(wr, defpos)) return defpos;
            for (var b = suT.First(); b != null; b = b.Next())
                if (!Committed(wr, b.key())) return b.key();
            for (var b = fields.PositionAt(0); b != null; b = b.Next())
            {
                if (!Committed(wr, b.key())) return b.key();
                if (tr.objects[b.key()] is TableColumn tc && tc.domain.elType is Domain rd
                    && !Committed(wr, rd.defpos))
                    return rd.defpos;
                if (b.value() is TRef tp && !Committed(wr, tp.value))
                    return tp.value;
                if (b.value() is TSet ts)
                    for (var c = ts.First(); c != null; c = c.Next())
                        if (c.Value() is TRef cp && !Committed(wr, cp.value))
                            return cp.value;
            }
            return -1;
        }
        public Record(long tb, CTree<long, TypedValue> fl, long pp, Context cx)
            : this(Type.Record, tb, fl, pp, cx)
        { }
        /// <summary>
        /// Constructor: a new Record (INSERT) from the Parser
        /// </summary>
        /// <param name="t">The Record or Update type</param>
        /// <param name="tb">The defining position of the table</param>
        /// <param name="fl">The field values</param>
        /// <param name="tb">The physical database</param>
        /// <param name="curpos">The current position in the datafile</param>
        protected Record(Type t, long tp, CTree<long, TypedValue> fl, long pp,
            Context cx) : base(t, pp, cx.db)
        {
            if (cx.tr == null || cx.db.user == null)
                throw new DBException("42105").Add(Qlx.USER);
            tabledefpos = tp;
            fields = fl;
            if (t != Type.Record3)
                _classification = cx.db.user.classification;
            if (cx.tr.triggeredAction > 0)
                triggeredAction = cx.tr.triggeredAction;
            if (cx._Ob(tp) is Table tb)
            {
                for (var b = tb.super.First(); b != null; b = b.Next())
                    suT += (b.key().defpos, true);
                siC += tb.sindexes; // snapshot is okay : don't even think about Fix!
                inC += tb.indexes; // Domains are keys: all have defpos -1L
            }
        }
        /// <summary>
        /// Constructor: a new Record (INSERT) from the buffer
        /// </summary>
        /// <param name="bp">The buffer</param>
        /// <param name="pos">The defining position</param>
        public Record(Reader rdr) : base(Type.Record, rdr)
        {  }
        /// <summary>
        /// Constructor: a new Record (INSERT) from the buffer
        /// </summary>
        /// <param name="t">The Record or Update type</param>
        /// <param name="bp">The buffer</param>
        /// <param name="pos">The defining position</param>
		protected Record(Type t, Reader rdr) : base(t, rdr) 
        {  }
        protected Record(Record x, Writer wr) : base(x, wr)
        {
            tabledefpos = wr.cx.Fix(x.tabledefpos);
            fields = CTree<long, TypedValue>.Empty;
            if (x.node > 0)
                wr.cx.uids += (x.node, defpos);
            for (var b = x.fields.PositionAt(0); b != null; b = b.Next())
                fields += (wr.cx.Fix(b.key()), b.value().Fix(wr.cx));
            subType = wr.cx.Fix(x.subType);
            suT = wr.cx.FixTlb(x.suT);
        }
        protected override Physical Relocate(Writer wr)
        {
            return new Record(this, wr);
        }
        /// <summary>
        /// Serialise this Record to the PhysBase
        /// </summary>
        /// <param name="r">Relocation information for positions</param>
		public override void Serialise(Writer wr) //LOCKED
        {
            wr.PutLong(tabledefpos);
            PutFields(wr);
            wr.cx.affected = (wr.cx.affected ?? Rvv.Empty) + (tabledefpos, (defpos, ppos));
            base.Serialise(wr);
        }
        /// <summary>
        /// Deserialise this Record from the buffer
        /// </summary>
        /// <param name="buf">the buffer</param>
		public override void Deserialise(Reader rdr)
        {
            tabledefpos = rdr.GetLong();
            GetFields(rdr);
            base.Deserialise(rdr);
            if (rdr.context.db.objects[tabledefpos] is Table tb)
            {
                for (var b = tb.super.First(); b != null; b = b.Next())
                    suT += (b.key().defpos, true);
                if (tb.colRefs.Count > 0L) // TRef are serialised as integers currently, need reconstructing
                    for (var b = tb.First(); b != null; b = b.Next())
                        if (rdr.context.db.objects[b.value()] is TableColumn tc
                            && tc.domain.kind == Qlx.REF
                            && rdr.context.db.objects[tc.domain.elType?.defpos ?? -1L] is Table rt
                            && Table.FindOrCreateRefDomain(rdr.context, rt) is Domain rf)
                        {
                            // (compatibility) compute the reference value if not provided (actual Null may be ok if column  optional)
                           if (!fields.Contains(tc.defpos)
                        && rt.FindPrimaryIndex(rdr.context) is Level3.Index px
                        && tc.keyMap != CTree<int, long>.Empty)
                            {
                                var k = CList<TypedValue>.Empty;
                                for (var c = px.keys.First(); c != null; c = c.Next())
                                {
                                    var p = c.key();
                                    if (!rdr.context.db.objects.Contains(p) && fields[p] is TypedValue v)
                                        k += v;
                                }
                                var rp = px.rows?.Get(new TList(px.keys,k),tb); // maybe optional
                                if (rp.ToLong() is long q)
                                    fields += (tc.defpos, new TRef(q, tb));
                            }
                            else if (fields[b.value()] is TInt vi)
                                fields += (tc.defpos, new TRef(vi.ToLong() ?? -1L, rf));
                        }
            }
        }
        /// <summary>
        /// Deserialise a tree of field values
        /// </summary>
        /// <param name="buf">The buffer</param>
        internal void GetFields(Reader rdr)
        {
            fields = CTree<long, TypedValue>.Empty;
            long n = rdr.GetLong();
            for (long j = 0; j < n; j++)
            {
                long c = rdr.GetLong();
                var (_, ndt) = rdr.GetColumnDomain(c); // nominal ob type from log
                var cdt = ndt.GetDataType(rdr); // actual ob type from buffer
                if (cdt != null)
                {
                    var tv = cdt.Get(rdr.log, rdr, ppos);
                    if (ndt == Domain.Document)
                        tv = new TDocument(tv.ToString());
                    fields += (c, tv);
                }
                else
                    fields += (c, TNull.Value);
            }
        }
        /// <summary>
        /// Serialise a set of field values
        /// </summary>
        /// <param name="r">Relocation information</param>
        internal virtual void PutFields(Writer wr)  //LOCKED
        {
            var cs = ColsFrom(wr.cx, extraTables+(tabledefpos,true), CTree<long, Domain>.Empty);
            wr.PutLong(fields.Count);
            for (var d = fields.PositionAt(0); d != null; d = d.Next())
                if (cs[d.key()] is Domain ndt && d.value() is TypedValue o)
                {
                    ndt = (Domain)Domain.FindOrCreateDomain(wr.cx,ndt).Fix(wr.cx);
                    var k = wr.cx.Fix(d.key());
                    wr.PutLong(k); // coldefpos
                    var dt = (Domain)o.dataType.Fix(wr.cx) ?? Domain.Null;
                    dt.PutDataType(ndt, wr);
                    dt.Put(o.Fix(wr.cx), wr);
                }
        }
        static CTree<long, Domain> ColsFrom(Context cx, CTree<long, bool> tbs, CTree<long, Domain> cdt)
        {
            for (var c = tbs.First(); c != null; c = c.Next())
            {
                var tb = cx.db.objects[c.key()] as Table ?? throw new PEException("PE00803");
                cdt += ColsFrom(cx, tb.super, cdt);
                cdt += tb.tableCols;
            }
            return cdt;
        }
        static CTree<long, Domain> ColsFrom(Context cx, CTree<Domain, bool> tbs, CTree<long, Domain> cdt)
        {
            for (var c = tbs.First(); c != null; c = c.Next())
            {
                var tb = cx.db.objects[c.key().defpos] as Table ?? throw new PEException("PE00803");
                cdt += ColsFrom(cx, tb.super, cdt);
                cdt += tb.tableCols;
            }
            return cdt;
        }
        public CList<TypedValue> MakeKey(CTree<int,long> cols)
        {
            var r = CList<TypedValue>.Empty;
            for (var b = cols.First(); b is not null; b = b.Next())
                if (b.value() is long p)
                    r += fields[p] ?? TNull.Value;
            return r;
        }
        public override DBException? Conflicts(Database db, Context cx, Physical that, PTransaction ct)
        {
            switch (that.type)
            {
                case Type.Drop:
                    {
                        var d = (Drop)that;
                        for (var b = RelTables(cx.db).First(); b != null; b = b.Next())
                            if (db.objects[b.key()] is Table table 
                                && d.delpos == table.defpos)
                                return new DBException("40012", d.delpos, that, ct);
                        for (var s = fields.PositionAt(0); s != null; s = s.Next())
                            if (s.key() == d.delpos)
                                return new DBException("40013", d.delpos, that, ct);
                        return null;
                    }
                case Type.Alter3:
                    {
                        if (((Alter3)that).table is Table at && tabledefpos==at.defpos)
                            return new DBException("40079", tabledefpos, that, ct);
                        break;
                    }
                case Type.Alter2:
                    {
                        if (((Alter2)that).table is Table at && tabledefpos==at.defpos)
                            return new DBException("40079", tabledefpos, that, ct);
                        break;
                    }
                case Type.Alter:
                    {
                        if (((Alter)that).table is Table at && tabledefpos==at.defpos)
                            return new DBException("40079", tabledefpos, that, ct);
                        break;
                    }
                case Type.EditType:
                    {
                        if (((EditType)that).defpos ==  tabledefpos)
                            return new DBException("40025", tabledefpos, that, ct);
                        break;
                    }
                case Type.Update: 
                case Type.Update1:
                case Type.Update2:
                case Type.Record:
                case Type.Record2:
                case Type.Record3:
         //       case Type.Record4:
                    {
                        var rec = (Record)that;
                  /*      if (tabledefpos != rec.tabledefpos)
                            break; */
                        for (var b = rec.inC.First(); b != null; b = b.Next())
                            if (MakeKey(b.key()).CompareTo(rec.MakeKey(b.key())) == 0)
                                return new DBException("40026", that);
                        break;
                    } 
                case Type.Delete2:
                case Type.Delete1:
                case Type.Delete:
                    {
                        var del = (Delete)that;
                        if (cx.db.objects[tabledefpos] is Table tb)
                        {
                            if (tb.sindexes.Contains(del.delpos))
                                return new DBException("40075", that);
                            for (var b = tb.colRefs.First(); b != null; b = b.Next())
                                for (var c=b.value().First();c!=null;c=c.Next())
                                if (fields[c.key()]?.ToLong() == del.delpos)
                                    throw new DBException("40027", del.delpos, that, ct);
                        }
                        for (var b=extraTables.First(); b != null; b=b.Next())
                            if (cx.db.objects[tabledefpos] is Table tc && tc.sindexes.Contains(del.delpos))
                                return new DBException("40075", that);
                        break;
                    }
            }
            return base.Conflicts(db, cx, that, ct);
        }
  /*      public static bool DifferentTables(Record a, Record b)
        {
            if (a.tabledefpos == b.tabledefpos) return false;
            var ab = (a as Record4)?.extraTables.First();
            var bb = (b as Record4)?.extraTables.First();
            for (; ab is not null && bb is not null; ab = ab.Next(), bb = bb.Next())
                if (ab.key().CompareTo(bb.key()) == 0) return false;
            return ab is null && bb is null;
        } */
        internal virtual Context Add(Context cx, Table tb, TableRow now)
        {
            if (tb.defpos < 0)
                return cx;
            for (var b = suT.First(); b != null; b = b.Next())   // update supertypes
                if (cx.db.objects[b.key()] is Table ta
                     && ta.defpos!=tb.defpos
                     && ta.tableRows[defpos]?.time != now.time)
                    cx = _Add(cx, ta, now);
            cx = _Add(cx,tb,now); // this updates tableRows and indexes
            return cx;
        }
        internal Context _Add(Context cx, Table tt, TableRow now)
        {
            if (tt.defpos < 0)
                return cx;
            tt = AddRow(tt, now, cx); // this updates tableRows and indexes
            tt += (Table.LastData, ppos);
            cx.db += tt;
            cx.Add(tt);
            cx.Install(tt);
            return cx;
        }
        /// <summary>
        /// Fix indexes for a new Record
        /// </summary>
        /// <param name="db"></param>
        /// <returns></returns>
        internal virtual Table AddRow(Table tt, TableRow now, Context cx)
        {
            if (cx.db == null)
                throw new PEException("PE69001");
            var vs = now.vals;
            for (var b = tt.colRefs.First(); b != null; b = b.Next())
                for (var c = b.value().First(); c != null; c = c.Next())
                    if (cx.db.objects[c.key()] is TableColumn co)
                        if (co.domain.kind == Qlx.REF
                        && cx.db.objects[co.domain.elType?.defpos ?? -1L] is Table rt
                        && rt.tableRows[vs[co.defpos]?.ToLong() ?? -1L] is TableRow rr)
                            vs = Add(tt, vs, co, rt, rr, cx);
                        else if (co.domain.kind == Qlx.SET
                            && cx.db.objects[co.domain.elType?.elType?.defpos ?? -1L] is Table sr
                            && vs[co.defpos] is TSet se)
                            for (var d = se.First(); d != null; d = d.Next())
                                if (sr.tableRows[d.Value()?.ToLong() ?? -1L] is TableRow dr)
                                    vs = Add(tt, vs, co, sr, dr, cx);
            tt += (Table.Ser, tt.serial + 1);
            now = new TableRow(now, tt.defpos, tt.serial, vs);
            if (cx.db is Transaction && tt.colRefs.Count > 0L && cx.next != null)
                cx.next.checkEdges += (now.defpos, now);
            for (var xb = tt.indexes.First(); xb != null; xb = xb.Next())
                for (var c = xb.value().First(); c != null; c = c.Next())
                    if (cx.db.objects[c.key()] is Level3.Index x
                        && x.MakeKey(now.vals) is CList<TypedValue> k && k[0] != TNull.Value)
                    {
                        if ((x.rows?.Contains(k) == true)
                            && x.rows?.Get(k, 0) is long q && q != now.defpos)
                            throw new DBException("23000", "duplicate key ", k);
                        x += (k, defpos);
                        cx.db += x;
                    }
            // If this is a record for an unlabelled node or edge type, check we have a note of the type
            if (cx.db.objects[tt.defpos] is Table nt && nt.NameFor(cx) == ""
                && nt.infos[cx.role.defpos] is ObInfo ni)
            {
                var ps = CTree<string, bool>.Empty;
                for (var b = nt.names.First(); b != null; b = b.Next())
                    ps += (b.key(), true);
                var s = cx.db.unlabelledNodeTypes[ps] ?? CTree<long, bool>.Empty;
                if (ps != CTree<string, bool>.Empty)
                    cx.db += (Database.UnlabelledNodeTypes, cx.db.unlabelledNodeTypes
                        + (ps, s + (nt.defpos, true)));
                if (nt != tt)
                    cx.db += tt;
            }
            tt += now;
            cx.db += tt;
            return tt;
        }
        /// <summary>
        /// When we get to here, all of the record values have been filled in and do not require changing.
        /// </summary>
        /// <param name="tt"></param>
        /// <param name="vs"></param>
        /// <param name="tc"></param>
        /// <param name="rt">The toType of the connector</param>
        /// <param name="rr">The referenced row</param>
        /// <param name="cx"></param>
        /// <returns></returns>
        /// <exception cref="DBException"></exception>
        CTree<long, TypedValue> Add(Table tt, CTree<long, TypedValue> vs, TableColumn tc, Table rt, TableRow rr, Context cx)
        {
            for (var b = rt.subtypes.First(); b != null; b = b.Next())
                if (cx._Ob(b.key()) is Table si && si.tableRows.Contains(rr.defpos))
                    Add(tt, vs, tc, si, rr, cx);
            rt = (Table)(cx.db.objects[rt.defpos] ?? throw new PEException("PE217401"));
            var cn = rt.sindexes[rr.defpos] ?? CTree<long, CTree<long, bool>>.Empty;
            var cc = cn[tc.defpos] ?? CTree<long, bool>.Empty;
            cc += (defpos, true);
            cn += (tc.defpos, cc);
            rt += (Table.SysRefIndexes, rt.sindexes + (rr.defpos, cn));
            cx.Add(rt);
            cx.db += rt;
            return vs;
        }
        protected virtual TableRow Now(Context cx)
        {
            return new TableRow(this, cx);
        }
        internal virtual void CheckFields(Context cx)
        {
            if (cx.db.objects[tabledefpos] is not Table tb) throw new DBException("42105").Add(Qlx.CONSTRAINT);
            //       var dm = tb._PathDomain(cx);
            for (var c = tb.First(); c != null; c = c.Next())
            {
                var p = c.value();
                if (tb.representation[p] is not Domain dv)
                    throw new PEException("PE10701");
                if (fields[p] is TypedValue v && v != TNull.Value)
                    if (dv.kind==Qlx.REF && dv.elType is Table nt 
                        && (cx.db.objects[nt.defpos] as Table)?.tableRows.Contains(v.ToLong() ?? -1L)==true)
                        continue;
                    else if (dv.operands != CTree<Domain,bool>.Empty)
                    {
                        for (var b = dv.operands.First(); b != null; b = b.Next())
                            if (cx.db.objects[b.key().defpos] is NodeType at 
                                && at.tableRows.Contains(v.ToLong() ?? -1L))
                                goto next;
                        throw new PEException("PE10706");
                    }
                    else if (!v.dataType.EqualOrStrongSubtypeOf(dv))
                    {
                        var nv = dv.Coerce(cx, v);
                        fields += (p, nv);
                    }
                next:;
            }
        }
        internal override DBObject? Install(Context cx)
        {
            if (cx.db.objects[tabledefpos] is not Table tb || tb.infos[tb.definer] is not ObInfo oi)
                throw new PEException("PE0301");
            var ost = subType;
            var tp = tabledefpos;
            var now = Now(cx);
            cx = Add(cx, tb, now);
            tb = cx.obs[tb.defpos] as Table ?? throw new PEException("PE30301");
            if (cx.db.mem.Contains(Database.Log))
                cx.db += (Database.Log, cx.db.log + (ppos, type));
            subType = ost;
            tabledefpos = tp;
            return tb;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(GetType().Name);
            sb.Append(' ');
            sb.Append(DBObject.Uid(defpos));
            sb.Append('[');
    //        var cm = ",";
            sb.Append(DBObject.Uid(tabledefpos));
    /*        for (var b = (this as Record4)?.extraTables.First(); b != null; b = b.Next())
            {
                sb.Append(cm); cm = ","; sb.Append(DBObject.Uid(b.key()));
            } */
            sb.Append(']'); 
            var cm = " ";
            for (var b = fields.PositionAt(0); b is not null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                sb.Append(cm); cm = ",";
                sb.Append(DBObject.Uid(k)); sb.Append('='); sb.Append(v.ToString());
                sb.Append('[');
                if (v.dataType.kind != Qlx.TYPE)
                    sb.Append(v.dataType.kind);
                else
                    sb.Append(v.dataType.name);
                sb.Append(']');
            }
            if (_classification != Level.D || type == Type.Update1)
            { sb.Append(" Classification: "); sb.Append(_classification); }
            return sb.ToString();
        }
    }
    /// <summary>
    /// For Record entries where values are subtypes of the expected types we can add type info
    /// </summary>
    internal class Record2 : Record
    {
        /// <summary>
        /// Constructor: a new Record (INSERT) from the buffer
        /// </summary>
        /// <param name="bp">The buffer</param>
        /// <param name="pos">The defining position</param>
        public Record2(Reader rdr) : base(Type.Record2, rdr) { }
        protected Record2(Type t, Reader rdr) : base(t, rdr) { }
        /// <summary>
        /// A new Record2 from the parser
        /// </summary>
        /// <param name="tb">The table the record is for</param>
        /// <param name="fl">The field values</param>
        /// <param name="st">The subtype defpos</param>
        /// <param name="bp">The physical database</param>
        /// <param name="curpos">The current position in the datafile</param>
        protected Record2(Type t, long tb, CTree<long,  TypedValue> fl, long st, 
            long pp, Context cx) : base(t, tb, fl, pp, cx)
        {
            subType = st;
        }
        protected Record2(Record2 x, Writer wr) : base(x, wr)
        {
            subType = wr.cx.Fix(x.subType);
        }
        protected override Physical Relocate(Writer wr)
        {
            return new Record2(this, wr);
        }
        /// <summary>
        /// Serialise this record to the PhysBase
        /// </summary>
        /// <param name="r">Relocation information for positions</param>
        public override void Serialise(Writer wr) //LOCKED
        {
            wr.PutLong(subType);
            base.Serialise(wr);
        }
        /// <summary>
        /// Deserialise this record from the buffer
        /// </summary>
        /// <param name="buf">the buffer</param>
        public override void Deserialise(Reader rdr)
        {
            subType = rdr.GetLong();
            base.Deserialise(rdr);
        }
    }
    /// <summary>
    /// For Record3 entries we also add classification info
    /// </summary>
    internal class Record3 : Record2
    {
        /// <summary>
        /// Constructor: a new Record (INSERT) from the buffer
        /// </summary>
        /// <param name="bp">The buffer</param>
        /// <param name="pos">The defining position</param>
        public Record3(Reader rdr) : base(Type.Record3, rdr) 
        { }
        protected Record3(Type t, Reader rdr) : base(t, rdr) { }
        /// <summary>
        /// A new Record1 from the parser
        /// </summary>
        /// <param name="tb">The table the record is for</param>
        /// <param name="fl">The field values</param>
        /// <param name="bp">The physical database</param>
        /// <param name="curpos">The current position in the datafile</param>
        public Record3(long tb, CTree<long, TypedValue> fl, long st, Level lv, long pp, Context cx)
            : base(Type.Record3, tb, fl, st, pp, cx)
        {
            if (cx.db.objects[st] is Table nt)
            {
                tb = nt.defpos; st = -1L;
            }
            _classification = lv;
        }
        /// <summary>
        /// A new Record1 from the parser
        /// </summary>
        /// <param name="tb">The table the record is for</param>
        /// <param name="fl">The field values</param>
        /// <param name="bp">The physical database</param>
        /// <param name="curpos">The current position in the datafile</param>
        public Record3(Type t, long tb, CTree<long, TypedValue> fl, long st, Level lv, long pp, Context cx)
            : base(t, tb, fl, st, pp, cx)
        {
            if (cx.db.objects[st] is Table nt)
            {
                tb = nt.defpos; st = -1L;
            }
            _classification = lv;
        }
        protected Record3(Record3 x, Writer wr) : base(x, wr)
        {
            _classification = x._classification;
        }
        protected override Physical Relocate(Writer wr)
        {
            return new Record3(this, wr);
        }
        /// <summary>
        /// Serialise this record to the PhysBase
        /// </summary>
        /// <param name="r">Relocation information for positions</param>
        public override void Serialise(Writer wr) //LOCKED
        {
            Level.SerialiseLevel(wr,_classification);
            base.Serialise(wr);
        }
        /// <summary>
        /// Deserialise this record from the buffer
        /// </summary>
        /// <param name="buf">the buffer</param>
        public override void Deserialise(Reader rdr)
        {
            _classification = Level.DeserialiseLevel(rdr);
            base.Deserialise(rdr);
        }
    }
 /*   /// <summary>
    /// Record4 is for nodes that are shared between node types.
    /// This is sufficiently unusual that it is handled like unlabelledNoddeTypes i.e. 
    /// the database knows them all individually, in db.joinedNodes
    /// </summary>
    internal class Record4 : Record3
    {
        public Record4(CTree<long,bool> tbs, CTree<long, TypedValue> fl, long st, 
            Level lv, long pp, Context cx) 
            : base(Type.Record4, tbs.First()?.key()??throw new PEException("PE50405"), 
                  fl, st, lv, pp, cx)
        {
            extraTables = tbs - tabledefpos;
        }
        public Record4(Reader rdr) : base(Type.Record4,rdr)
        { }
        protected Record4(Record4 x, Writer wr) : base(x, wr)
        {
            extraTables = wr.cx.FixTlb(x.extraTables);
        }
        protected override Physical Relocate(Writer wr)
        {
            return new Record4(this,wr);
        }
        internal override DBObject? Install(Context cx)
        {
            Table? r = null;
            var ts = extraTables + (tabledefpos, true);
            var jt = CTree<Domain, bool>.Empty;
            var now = Now(cx);
            for (var b = ts.First(); b != null; b = b.Next())
            {
                if (cx._Ob(b.key()) is not Table tb || tb.infos[tb.definer] is not ObInfo oi)
                    throw new PEException("PE0301");
                cx = Add(cx, tb, now);
                jt += (tb, true);
                r = tb;
            }
            Table? nj;
            if (cx.db.objects[cx.db.joinedTypes[jt]] is Table jd)
                nj = jd;
            else
            {
                nj= (Table)(cx.Add(new PType2("", Domain.TypeSpec, jt, Transaction.Executables,cx.db.nextPos, cx))
                    ??throw new DBException("42105"));
                cx.db += (Database.JoinedTypes, cx.db.joinedTypes + (jt,nj.defpos));
            }
            cx.db += nj + (Table.TableRows, nj.tableRows + (defpos, now));
            if (cx.db.mem.Contains(Database.Log))
                cx.db += (Database.Log, cx.db.log + (ppos, type));
            return r ?? throw new PEException("PE0302");
        }
        public override void Deserialise(Reader rdr)
        {
            var n = rdr.GetInt();
            for (var i = 0; i < n; i++)
                extraTables += (rdr.GetLong(),true);
            base.Deserialise(rdr);
        }
        public override void Serialise(Writer wr)
        {
            var n = (int)extraTables.Count;
            wr.PutInt(n);
            for (var b = extraTables.First(); b != null && n-- > 0; b = b.Next())
                wr.PutLong(b.key());
            base.Serialise(wr);
        }
    } */
}
