using Pyrrho.Common;
using System.Globalization;
using Pyrrho.Level3;
using Pyrrho.Level4;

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
    /// A new Domain definition
    /// </summary>
    internal class PDomain : Defined
    {
        /// <summary>
        /// The defining position of the Domain
        /// </summary>
		public virtual long defpos { get { return ppos; } }
        internal Domain domain = Domain.Null;
        internal Domain? element = null;
        internal long domdefpos = -1L;

        public override long Dependent(Writer wr, Transaction tr)
        {
            if (element != null && !Committed(wr, element.defpos))
                return element.defpos;
            if (domain.orderFunc != null && !Committed(wr, domain.orderFunc.defpos))
                return domain.orderFunc.defpos;
            return -1L;
        }
        /// <summary>
        /// Constructor: a new Domain definition from the Parser
        /// </summary>
        /// <param name="t">The PDomain type</param>
        /// <param name="nm">The name of the domain, null for a standard type</param>
        /// <param name="dt">The base type</param>
        /// <param name="dl">The precision or length</param>
        /// <param name="sc">The scale</param>
        /// <param name="ch">The charset</param>
        /// <param name="co">The collation</param>
        /// <param name="dv">The default value</param>
        /// <param name="sd">The base structure definition if any</param>
        /// <param name="pb">The local database</param>
        public PDomain(Type t, string nm, Qlx dt, int dl, int sc, CharSet ch,
            string co, string dv, Domain? sd, long pp, Context cx)
            : base(t, pp, cx, nm, Grant.AllPrivileges)
        {
            var v = (dv == "") ? null : Domain.For(dt).Parse(cx.db.uid, dv, Context._system);
            domdefpos = pp;
            name = nm;
            domain = new Domain(pp, dt, BTree<long, object>.Empty
                + (DBObject._Depth, QlValue._Depths(element))
                + (Domain.Precision, dl) + (Domain.Scale, sc)
                + (Domain.Charset, ch) + (DBObject.LastChange, pp)
                + (Domain.Culture, CultureInfo.GetCultureInfo(co))
                + (Domain.DefaultString, dv)
                + (ObInfo.Name, nm));
            if (sd is not null)
            {
                if (dt == Qlx.ARRAY || dt == Qlx.MULTISET || dt == Qlx.SET || dt == Qlx.REF || dt==Qlx.LIST)
                {
                    element = sd;
                    domain += (Domain.Element, sd);
                } else
                throw new PEException("PE090601");
            }
            if (v != null)
                domain += (Domain.Default, v);
        }
        public PDomain(string nm, Domain dt, long pp, Context cx)
            : this(Type.PDomain, nm, dt, pp, cx) 
        { }

        protected PDomain(Type t, string nm, Domain dt, long pp, Context cx)
        : base(t, pp, cx, nm, Grant.AllPrivileges)
        {
            domain = dt + (ObInfo.Name, nm);
        }
        /// <summary>
        /// This routine is called from Domain.Create() and ParseConnector
        /// If dt has representation, the context will have a suitable structure
        /// </summary>
        /// <param name="dt">To be committed: may have representation</param>
        /// <param name="pp">The defpos to use</param>
        /// <param name="cx">The context</param>
        public PDomain(Domain dt, long pp, Context cx)
            : this(Type.PDomain, dt, pp, cx) { }
        protected PDomain(Type t, Domain dt, long pp, Context cx)
        : base(t, pp, cx, dt.name, Grant.AllPrivileges)
        {
            domain = (Domain)dt.Relocate(pp);
            cx.db += domain;
        }
        /// <summary>
        /// Constructor: a new Domain definition from the buffer
        /// </summary>
        /// <param name="bp">The buffer</param>
        /// <param name="pos">The defining position</param>
		public PDomain(Reader rdr) : this(Type.PDomain, rdr)
        { }
        /// <summary>
        /// Constructor: a new Domain definition from the buffer
        /// </summary>
        /// <param name="t">The PDomain type</param>
        /// <param name="bp">The buffer</param>
        /// <param name="pos">The defining position</param>
		protected PDomain(Type t, Reader rdr) : base(t, rdr) 
        {
            domain += (DBObject.Definer, rdr.context.role.defpos);
        }
        protected PDomain(PDomain x, Writer wr) : base(x,wr)
        {
            domain = (Domain)x.domain.Relocate(wr.cx);
        }
        protected virtual PDomain New(Writer wr)
        {
            return new PDomain(this, wr);
        }
        protected override Physical Relocate(Writer wr)
        {
            return New(wr);
        }
        /// <summary>
        /// Serialise this Physical to the PhysBase
        /// </summary>
        /// <param name="r">Relocation information for positions</param>
        public override void Serialise(Writer wr) //LOCKED
		{
            if (domain.operands!=CTree<Domain,bool>.Empty)
                throw new PEException("PE916");
            wr.PutString(domain.name);
            wr.PutInt((int)domain.kind);
            wr.PutInt(domain.prec);
            wr.PutInt(domain.scale);
            wr.PutInt((int)domain.charSet);
            wr.PutString(domain.culture.Name);
            wr.PutString(domain.defaultString);
            if (domain.elType is not null)
            {
                var et = (Domain)domain.elType.Fix(wr.cx);
                wr.PutLong(et.defpos);
                wr.cx.db += domain;
            }
            else
                wr.PutLong(-1L);
 			base.Serialise(wr);
		}
        /// <summary>
        /// Deserialise this Physical from the buffer
        /// </summary>
        /// <param name="buf">the buffer</param>
        public override void Deserialise(Reader rdr)
        {
            name = rdr.GetString();
            var kind = (Qlx)rdr.GetInt();
            domain = new Domain(ppos,BTree<long, object>.Empty
                + (ObInfo.Name, name) + (Domain.Kind,kind)
                + (Domain.Precision, rdr.GetInt())
                + (Domain.Scale, rdr.GetInt())
                + (Domain.Charset, (CharSet)rdr.GetInt())
                + (Domain.Culture, GetCulture(rdr.GetString())));
            var ds = rdr.GetString();
            if (ds.Length > 0
                && kind == Qlx.CHAR && ds[0] != '\'')
            {
                ds = "'" + ds + "'";
                domain += (Domain.DefaultString, ds);
            }
            if (rdr.context._Ob(rdr.GetLong()) is Domain sd)
            {
                element = sd;
                domain += (Domain.Element, sd);
            }
            base.Deserialise(rdr);
            rdr.context.db += domain;
            rdr.Setup(this);
        }
        internal static CultureInfo GetCulture(string s)
        {
            if (s == "" || s == "UCS_BINARY")
                return CultureInfo.InvariantCulture;
            return CultureInfo.GetCultureInfo(s);
        }
        public override DBException? Conflicts(Database db, Context cx, Physical that, PTransaction ct)
        {
            var nm = domain.name;
            switch(that.type)
            {
                case Type.PType:
                case Type.PType1:
                    if (nm == ((PType)that).dataType.name)
                        return new DBException("40022", nm, that, ct);
                    break;
                case Type.PDomain1:
                case Type.PDomain:
                    if (nm == ((PDomain)that).name)
                        return new DBException("40022", nm, that, ct);
                    break;
                case Type.PTable:
                case Type.PTable1:
                    if (nm == ((PTable)that).name)
                        return new DBException("40032", nm, that, ct);
                    break;
                case Type.PView:
                    if (nm == ((PView)that).name)
                        return new DBException("40032", nm, that, ct);
                    break;
                case Type.PRole1:
                case Type.PRole:
                    if (nm == ((PRole)that).name)
                        return new DBException("40035", nm, that, ct);
                    break;
                case Type.RestView1:
                case Type.RestView:
                    if (nm == ((PRestView)that).name)
                        return new DBException("40032", nm, that, ct);
                    break;
                case Type.Change:
                    if (nm == ((Change)that).name)
                        return new DBException("40032", nm, that, ct);
                    break;
                case Type.Drop:
                    if (defpos==((Drop)that).delpos)
                        return new DBException("40016", nm, that, ct);
                    break;
            }
            return base.Conflicts(db, cx, that, ct);
        }
        internal override DBObject? Install(Context cx)
        {
            var ro = cx.db.role ?? throw new DBException("42105").Add(Qlx.DOMAIN);
            var dt = domain;
            var priv = Grant.Privilege.Usage | Grant.Privilege.GrantUsage;
            var oi = new ObInfo(domain.name, priv);
            dt += (DBObject.LastChange, ppos);
            dt += (DBObject.Infos, new BTree<long, ObInfo>(ro.defpos, oi));
            cx.Add(dt);
            var st = CTree<string,long>.Empty;
            for (var b = dt.rowType.First(); b != null; b = b.Next())
                if (b.value() is long bp && dt.representation[bp] is DBObject ob && ob.NameFor(cx) is string n)
                    st += (n, bp);
            if (domain.name != "" && domain.infos[cx.role.defpos] is ObInfo di)
            {
                ro = ro + (Role.DBObjects, ro.dbobjects + (domain.name, ppos));
                if (di.metadata.Contains(Qlx.NODETYPE)==true)
                    ro += (Role.NodeTypes, ro.nodeTypes + (domain.name, defpos));
                if (di.metadata.Contains(Qlx.EDGETYPE)==true)
                    ro += (Role.EdgeTypes, ro.edgeTypes + (domain.name, defpos));
            }
            cx.Install(dt);
            cx.db += (Database.Types, cx.db.types + (dt, dt.defpos));
            if (dt.kind == Qlx.REF)
            {
                if (dt.elType is null) throw new PEException("PE79201");
                cx.db += (Database.RefTypes, cx.db.refTypes + (dt.elType.defpos, dt.defpos));
            }
            cx.db += ro;
            if (cx.db.mem.Contains(Database.Log))
                cx.db += (Database.Log, cx.db.log + (ppos, type));
            return dt;
        }
        internal override bool NeededFor(Database db, BTree<long, Physical> physicals)
        {
            if (!ifNeeded)
                return true;
            if (domain.kind != Qlx.REF)
                return true;
            if (domain.elType is Domain ed)
                for (var b = physicals.First(); b != null; b = b.Next())
                {
                    if (b.value() is Record r)
                        for (var c = r.fields.First(); c != null; c = c.Next())
                            if (c.value() is TRef rf && rf.dataType.elType is Domain rt
                                && (rt.defpos == domain.elType?.defpos
                                    || rt.super.Contains(ed)))
                                return true;
                }
            return false;
        }
        /// <summary>
        /// A readable version of the Physical
        /// </summary>
        /// <returns>the string representation</returns>
        public override string ToString()
        {
            return domain.ToString();
        }
    }

    /// <summary>
    /// used for Interval types
    /// </summary>
    internal class PDateType : PDomain
    {
         /// <summary>
        /// Constructor: a new date type from the Parser
        /// </summary>
        /// <param name="nm">the name of the type</param>
        /// <param name="ki">the base date type</param>
        /// <param name="st">the starting field</param>
        /// <param name="en">the ending field</param>
        /// <param name="pr">the precision</param>
        /// <param name="sc">the scale</param>
        /// <param name="dv">the default value</param>
        /// <param name="pp">the physical position</param>
        /// <param name="cx">the context</param>
        public PDateType(string nm, Qlx ki, Qlx st, Qlx en, int pr, byte sc, string dv, 
            long pp, Context cx)
            : base(Type.PDateType,nm,ki,pr,sc,CharSet.UCS,"",dv,
                  null, pp, cx)
        {
            domain = domain + (Domain.Start, st) + (Domain.End, en);
        }
        /// <summary>
        /// Constructor: a date type from the file buffer
        /// </summary>
        /// <param name="bp">the buffer</param>
        /// <param name="pos">the buffer position</param>
        public PDateType(Reader rdr) : base(Type.PDateType, rdr) { }
        protected PDateType(PDateType x, Writer wr) : base(x, wr) {  }
        protected override Physical Relocate(Writer wr)
        {
            return new PDateType(this, wr);
        }
        /// <summary>
        /// Serialise a date type descriptor
        /// </summary>
        /// <param name="r">the relocation information</param>
        public override void Serialise(Writer wr) //locked
        {
            wr.PutInt(IntervalPart(domain.start));
            wr.PutInt(IntervalPart(domain.end));
            base.Serialise(wr);
        }
        /// <summary>
        /// Deserialise a date type descriptor
        /// </summary>
        /// <param name="buf">the buffer</param>
        public override void Deserialise(Reader rdr)
        {
            Qlx start = GetIntervalPart(rdr);
            Qlx end = GetIntervalPart(rdr);
            base.Deserialise(rdr);
        }
        /// <summary>
        /// Facilitate quick decoding of the interval fields
        /// </summary>
        internal static Qlx[] intervalParts = new Qlx[] { Qlx.YEAR, Qlx.MONTH, Qlx.DAY, Qlx.HOUR, Qlx.MINUTE, Qlx.SECOND };
        /// <summary>
        /// helper for encoding interval fields
        /// </summary>
        /// <param name="e">YEAR, MONTH, DAY, HOUR, MINUTE, SECOND</param>
        /// <returns>corresponding integer 0,1,2,3,4,5</returns>
        internal static int IntervalPart(Qlx e)
        {
            switch (e)
            {
                case Qlx.YEAR: return 0;
                case Qlx.MONTH: return 1;
                case Qlx.DAY: return 2;
                case Qlx.HOUR: return 3;
                case Qlx.MINUTE: return 4;
                case Qlx.SECOND: return 5;
            }
            return -1;
        }
        static Qlx GetIntervalPart(Reader rdr)
        {
            int j = rdr.GetInt();
            if (j < 0)
                return Qlx.NULL;
            return intervalParts[j];
        }
        public override string ToString()
        {
            return "PDateType " + base.ToString();
        }
    }

    internal class PDomain1 : PDomain
    {
        public PDomain1(string nm, Domain dt, long pp, Context cx)
            : base(Type.PDomain1, nm, dt, pp, cx) { }
        /// <summary>
        /// Constructor: a object type from the file buffer
        /// </summary>
        /// <param name="bp">the buffer</param>
        /// <param name="pos">the buffer position</param>
        public PDomain1(Reader rdr) : this(Type.PDomain1, rdr) { }
        protected PDomain1(Type t, Reader rdr) : base(t, rdr) { }
        protected PDomain1(PDomain1 x, Writer wr) : base(x, wr) {  }
        protected override Physical Relocate(Writer wr)
        {
            return new PDomain1(this, wr);
        }
        /// <summary>
        /// Deserialise an OWL domain descriptor
        /// </summary>
        /// <param name="buf">the buffer</param>
        public override void Deserialise(Reader rdr)
        {
            string ur = rdr.GetString();
            string ab = rdr.GetString();
            base.Deserialise(rdr);
        }
        public override string ToString()
        {
            return "PDomain1 " + base.ToString();
        }
    }
}
