using Pyrrho.Common;
using Pyrrho.Level1;
using Pyrrho.Level2;
using Pyrrho.Level3;
using Pyrrho.Level5;
using System.Data.Common;
using System.Data.SqlTypes;
using System.Net;
using System.Runtime.InteropServices.Marshalling;
using System.Runtime.Intrinsics.Arm;
using System.Text;
// Pyrrho Database Engine by Malcolm Crowe at the University of the West of Scotland
// (c) Malcolm Crowe, University of the West of Scotland 2004-2026
//
// This software is without support and no liability for damage consequential to use.
// You can view and test this code
// You may incorporate any part of this code in other software if its origin 
// and authorship is suitably acknowledged.

namespace Pyrrho.Level4
{
    /// <summary>
    /// A Context contains the main obs structures for analysing the meaning of SQL. 
    /// Each Context maintains an indexed set of its enclosed Contexts (named blocks, tables, routine instances etc).
    /// RowSet and Activation are the families of subclasses of Context. 
    /// Contexts and Activations form a stack in the normal programming implementation sense for execution,
    /// linked downwards by staticLink and dynLink. There is a pushdown Variables structure, so that 
    /// this[Ident] gives access to the TypedValue for that Ident at the top level. 
    /// (The SQL programming language does not need access to deeper levels of the activation stack.)
    /// A Context or Activation can have a pointer to the start of the currently executing query (called query).
    /// During parsing Queries are constructed: the query currently being worked on is called cur in the staticLink Context,
    /// parsing proceeds left to right, with nested RowSet instances backward loinked using the enc field. 
    /// 
    /// All Context information is volatile and scoped to within the current transaction,for which it may contain a snapshot.
    /// Ideally Context should be immutable (a subclass of Basis), but we do not do this because QlValue::Eval can affect
    /// the current ReadConstraint and ETag, and these changes must be placed somewhere. The Context is the simplest.
    /// 
    /// So Context is mutable: but places we have the separate Contexts are important. 
    ///     1. The first step in Commit is to create Reader and a Writer based on the Database and not the Transaction
    ///     Then wr.cx.db is extended by the committed objects from the Transaction (see Physical.Commit)
    ///     2. During Parsing, the parsing context contains the evolving Transaction (i.e. cx.db is tr)
    ///     3. During Execution we can have temporary Contexts/Activations for doing aggregations, triggers,
    ///     recursion and exception handling
    /// </summary>
    internal class Context
    {
        static long _cxid = 0L;
        internal long nid = 0L; // for creating new identifiers for export
        internal static Context _system => new(Database._system);
        internal readonly long cxid = ++_cxid;
        public User? user => db.user;
        public Role role => db.role;
        internal Context? next, parent = null; // contexts form a stack (by nesting or calling)
        internal Rvv affected = Rvv.Empty;
        public BTree<long, TRow> cursors = BTree<long, TRow>.Empty;
        internal CTree<long, bool> restRowSets = CTree<long, bool>.Empty;
        public long nextHeap = -1L, parseStart = -1L;
        internal Domain? result = null,lastret = null;
        internal CTree<long, TypedValue> values = CTree<long, TypedValue>.Empty;
        public TypedValue val = TNull.Value;
        public Domain valueType => result ?? val?.dataType ?? Domain.Null;
        internal Database db = Database.Empty;
        internal Connection conn;
        internal string? url = null;
        internal Transaction? tr => db as Transaction;
        internal BList<TriggerActivation> deferred = BList<TriggerActivation>.Empty;
        internal BTree<long, TableRow> checkEdges = BTree<long, TableRow>.Empty; // edges and multiplcity
        internal BList<Exception> warnings = BList<Exception>.Empty;
        internal ObTree obs = ObTree.Empty; // database objects with metadata for the current role
        // these 3 fields help with Fix(dp) during instancing (for Views)
        internal long instDFirst = -1L; // first uid for instance dest
        internal long instSFirst = -1L; // first uid in framing
        internal long instSLast = -1L; // last uid in framing
        internal BTree<int, ObTree> depths = BTree<int, ObTree>.Empty;
        internal CTree<long, CTree<long, bool>> forReview = CTree<long, CTree<long, bool>>.Empty; // QlValue,RowSet
        internal BTree<long, BList<BTree<long, object>>> forApply = BTree<long, BList<BTree<long, object>>>.Empty;// RowSet, props
        internal CTree<long, Domain> groupCols = CTree<long, Domain>.Empty; // Domain; GroupCols for a Domain with Aggs
        internal BTree<long, BTree<TRow, BTree<long, Register>>> funcs = BTree<long, BTree<TRow, BTree<long, Register>>>.Empty; // Agg GroupCols
        internal BTree<long, BTree<long, TableRow>> newTables = BTree<long, BTree<long, TableRow>>.Empty;
        internal CTree<Domain,long> newTypes = CTree<Domain,long>.Empty; // uncommitted types
        internal BTree<long,Names> defs = BTree<long,Names>.Empty; // nested lexical scopes
        internal Qlx inclusionMode = Qlx.ANY;
        internal CTree<long,CTree<long,CTree<long,(int,CTree<long,TypedValue>)>>> paths // shortest/longest
            = CTree<long,CTree<long,CTree<long,(int,CTree<long,TypedValue>)>>>.Empty; // GqlPath,TNode,TNode,Bindings
        internal Names names = Names.Empty; // QlValue names in current scope
        internal Names dnames = Names.Empty; // non-QlValue (e.g. Domain, TableColumn) names in current scope
        internal Names anames = Names.Empty; // ambient names (i.e. outside current scope)
        internal CTree<long, CTree<long, CTree<string, Qlx>>> model = CTree<long, CTree<long, CTree<string, Qlx>>>.Empty; // ad-hoc graph model
        internal int sD => (int)defs.Count; // used for forgetting blocks of names
        internal long offset = 0L; // set in Framing._Relocate, constant during relocation of compiled objects
        internal TSchema? schema = null; // current graph schema, set by USE or CREATE
        internal TGraph? graph = null; // current graph, set by USE or CREATE
        internal TGraphType? graphType = null; // current graph type, set by USE or CREATE
        internal enum ParsingGQL { No = 0, Insert = 1, Match = 2, Schema = 4, Yes = 5 };
        internal ParsingGQL parsingGQL = ParsingGQL.No;
        internal CTree<long, long> undefined = CTree<long, long>.Empty;
        // bindings, and cache of RowSetPredicate RowSet (not initialised from parent, not copied to parent on exit)
        public BTree<long, Domain> bindings = BTree<long,Domain>.Empty;
        internal CTree<long,long> uids =CTree<long,long>.Empty;
        internal BTree<long, DBObject> toFix = BTree<long, DBObject>.Empty; // Fix these objects on next Commit
        /// <summary>
        /// Used in Replace cascade
        /// </summary>
        internal ObTree done = ObTree.Empty;
        internal BList<(DBObject, DBObject)> todo = BList<(DBObject, DBObject)>.Empty;
        internal bool replacing = false;
        /// <summary>
        /// Used for prepared statements
        /// </summary>
        internal CList<long> qParams = CList<long>.Empty;
        /// <summary>
        /// The current or latest statement
        /// </summary>
        public Executable? exec = null;
        /// <summary>
        /// local syntax namespace defined in XMLNAMESPACES or elsewhere,
        /// indexed by prefix
        /// </summary>
        internal BTree<string, string> nsps = BTree<string, string>.Empty;
        /// <summary>
        /// Used for View processing: lexical positions of ends of keymap
        /// </summary>
        internal BList<Ident> viewAliases = BList<Ident>.Empty;
        internal ExecuteStatus parse = ExecuteStatus.Obey;
        internal CTree<long, bool> rdC = CTree<long, bool>.Empty; // read TableColumns defpos
        internal CTree<long, CTree<long, bool>> rdS = CTree<long, CTree<long, bool>>.Empty; // specific read TableRow defpos
        internal BTree<Audit, bool> auds = BTree<Audit, bool>.Empty;
        internal CTree<long, TypedValue> binding = CTree<long, TypedValue>.Empty;
        internal CTree<long, CTree<long,bool>> newNodes = CTree<long, CTree<long,bool>>.Empty; // GqlNode to Record
        internal CTree<long, CTree<long, bool>> nodesDone = CTree<long, CTree<long, bool>>.Empty; // Trigger to GqlNode
        internal CTree<long, CTree<long, CTree<string, TMetadata>>> metaPending
            = CTree<long, CTree<long, CTree<string, TMetadata>>>.Empty; internal CTree<CTree<string, bool>, long> unlabelledNodeTypesInfo = CTree<CTree<string, bool>, long>.Empty;
        internal CTree<CTree<string, bool>, long> unlabelledEdgeTypesInfo = CTree<CTree<string, bool>, long>.Empty;
        public int rconflicts = 0, wconflicts = 0;
        /// <summary>
        /// We only send versioned information if 
        /// a) the pseudocolumn VERSIONING has been requested or
        /// b) Protocol.Get has been used (POCO Versioned library) or
        /// c) there is a RestRowSet or
        /// d) we are preparing an HttpService Response
        /// </summary>
        internal bool versioned = false;
        internal Context(Database db, Connection? con = null)
        {
            next = null;
            cxid = db.lexeroffset;
            conn = con ?? new Connection();
            obs = ObTree.Empty;
            nextHeap = conn.nextPrep;
            parseStart = 0L;
            this.db = db;
        }
        internal Context(Database db, Context cx)
        {
            next = null;
            cxid = db.lexeroffset;
            conn = cx.conn;
            if (conn.props["GraphType"] is string gn)
                cx.graphType = cx.role.catalog[gn] as TGraphType;
            if (conn.props["Graph"] is string g)
                cx.graph = cx.role.catalog[g] as TGraph;
            nextHeap = conn.nextPrep;
            parseStart = 0L;
            toFix = cx.toFix;
            this.db = db;
            if (db is Transaction)
            {
                rdS = cx.rdS;
                rdC = cx.rdC;
                checkEdges = cx.checkEdges;
            }
        }
        internal Context(Context cx)
        {
            next = cx;
            db = cx.db;
            conn = cx.conn;
            nextHeap = cx.nextHeap;
            parseStart = cx.parseStart;
            values = cx.values;
            obs = cx.obs;
            anames = cx.anames;
            defs = cx.defs;
            names = cx.names;
            newNodes = cx.newNodes;
            depths = cx.depths;
            obs = cx.obs;
            cursors = cx.cursors;
            val = cx.val;
            parent = cx.parent; // for triggers
            CatalogPath(role.homeGraph);
            rdC = cx.rdC;
            rdS = cx.rdS;
            toFix = cx.toFix;
            nid = cx.nid;
            restRowSets = cx.restRowSets;
            groupCols = cx.groupCols;
            // and maybe some more?
        }
        internal Context(Context c, Role r, User u) : this(c)
        {
            db = db + (Database.Role, r) + (Database.User, u);
        }
        internal (DBObject?,Ident?) Lookup(Ident n, long f = -1L)
        {
            var p = names[n.ToString()];
            if (p.Item2>0L && _Ob(p.Item2) is DBObject ob)
                return (ob, null);
            var (o, s) = Lookup(names, n, f);
            if (o is null && defs[Lookup(n.ident)?.defpos ?? -1L] is Names ns && n.sub is not null)
                (o, s) = Lookup(ns, n.sub);
            return (o,s);  
        }
        internal DBObject? Lookup(string n)
        {
            return _Ob(names[n].Item2);
        }
        internal DBObject? Lookup(Names ns,string n)
        {
            return ns.Contains(n)?_Ob(ns[n].Item2):null;
        }
        internal DBObject? Lookup(BTree<long,Names> s, string n)
        {
            for (var b = s.Last(); b != null; b = b.Previous())
                if (b.value() is Names t
                    && t.Contains(n) && _Ob(t[n].Item2) is DBObject ob)
                    return ob;
            return null;
        }
        internal (DBObject?, Ident?) Lookup(Names t, Ident n,long f=-1L)
        {
            var p = t[n.ident].Item2;
            if (p!=0L && _Ob(p) is DBObject ob)
            {
                var ns = defs[ob.defpos]??ob.names;
                if (ob is GqlNode g)
                {
                    if (n.sub?.ident is string nm && g.domain is Domain gd)
                    {
                        if (gd.kind == Qlx.UNION)
                        {
                            Domain d = Domain.Content;
                            QlValue q = SqlNull.Value; 
                            for (var a = gd.operands.First();a!=null;a=a.Next())
                                if (a.key().infos[role.defpos] is ObInfo ai && ai.names[nm].Item2 is long ap 
                                    && a.key().representation[ap] is Domain at)
                                {
                                    if (d.kind == Qlx.CONTENT)
                                        d = at;
                                    else if (at.kind != d.kind)
                                        throw new DBException("22G03", at.kind);
                                    q = (QlValue)Add(new SqlField(n.uid, nm, -1, f, at, g.defpos));
                                    if (at.kind == Qlx.REF && at.elType is Domain rd
                                                   && rd.infos[role.defpos] is ObInfo ri
                                                   && n.sub.sub is Ident ss
                                                   && Lookup(ri.names, ss, f).Item1 is QlValue ao)
                                        q = (QlValue)(Add(new SqlValueExpr(ss, this, Qlx.DOTTOKEN, q, ao, Qlx.NO)));
                                    break;
                                }
                            return (q, null);
                        } 
                        if (gd.names[nm].Item2 is long np  && gd.representation[np] is Domain dt)
                        {
                            var af = (QlValue)Add(new SqlField(n.uid, nm, -1, g.defpos, dt, np));
                            if (n.sub.sub is Ident sn)
                            {
                                var ss = ((Domain?)db.objects[dt.defpos])?.infos[role.defpos]?.names;
                                if (ss?[sn.ident].Item2 is long sp)
                                    af = (QlValue)Add(new SqlValueExpr(sn.uid-1,this,Qlx.DOTTOKEN,af,
                                        new QlValue(sn,BList<Ident>.Empty,this,dt),Qlx.NO));
                            }
                            return (af, null);
                        }
                    }
                    if (n.sub?.ident == "REF")
                        return (Add(new SqlFunction(n.lp, n.uid, this, Qlx.REF, g, null, null, Qlx.NO)), null);
                }
                if (ob is QlValue || ob is RowSet || ob is Procedure)
                { 
                    if (ns != Names.Empty && n.sub is Ident os)
                        return Lookup(ns, os);
                    return (ob, n.sub);
                }
                else if (f>0L || parsingGQL==ParsingGQL.No)
                {
                    var nf = GetUid();
                    var q = new QlInstance(n.lp, nf, this, n.ident, f, ob);
                    Add(q);
                    ns = ob.domain.infos[role.defpos]?.names ?? Names.Empty;
                    if (ns != Names.Empty && n.sub is Ident ps)
                        return Lookup(ns, ps, nf);
                    return (q, null);
                }
            }
            return (null, n);
        }
        internal Names ApplyDone(Names ns)
        {
            var r = Names.Empty;
            for (var b = ns.First(); b != null; b = b.Next())
            {
                var p = b.value();
                if (done[p.Item2] is DBObject nb)
                    r += (b.key(), (p.Item1,nb.defpos));
                else
                    r += (b.key(), p);
            }
            return r;
        }
        internal BTree<long,Names> ApplyDone(BTree<long,Names> ds)
        {
            var r = BTree<long,Names>.Empty;
            for (var b = ds.First(); b != null; b = b.Next())
                r += (b.key(),ApplyDone(b.value()));
            return r;
        }
        internal bool Known(string n)
        {
            return Lookup(n) is not null;
        }
        internal bool Known(BList<BTree<string,(int,long)>>? nl,string n)
        {
            for (var b=nl?.Last();b!=null;b=b.Previous())
                if (b.value() is BTree<string,(int,long)> t && t.Contains(n))
                    return true;
            return false;
        }
        internal void CatalogPath(string ident)
        {
            if (ident == "")
                return;
            var ss = ident.Split('/');
            for (var i = 0; i < ss.Length; i++)
                CatPath(ss[i]);
        }
        /// <summary>
        /// Process a component of the catalog path, and update the following:
        /// cx.ownerRole, cx.graphType and cx.graph 
        /// (note that any of these can be or be set to null) 
        /// </summary>
        /// <param name="n"></param>
        private void CatPath(string n)
        {
            if (n == ".")
                return;
            if (n == "") // it's an absolute path: go to the top
            { schema = null; graphType = null; graph = null; }
            else if (n == "..")
            {
                if (graph != null)
                    graph = null;
                else if (graphType != null)
                    graphType = null;
                else
                    schema = null;
            }
            else if (role.catalog[n] is TGraph gn)
                 graph = gn;
            else if (role.catalog[n] is TGraphType gt)
                graphType = gt;
        }
        internal CTree<long, bool> Needs(CTree<long, bool> nd,
        RowSet rs, Domain dm)
        {
            var s = (long)(rs.mem[RowSet._CountStar] ?? -1L);
            for (var b = dm?.rowType.First(); b != null; b = b.Next())
                if (b.value() is long p && p != s)
                    for (var c = obs[p]?.Needs(this, rs.defpos).First(); c != null; c = c.Next())
                    {
                        var u = c.key();
                        nd += (u, true);
                    }
            return nd;
        }
        internal string Alias()
        {
            return "C_" + (++nid);
        }
        internal CTree<long, bool> Needs(CTree<long, bool> nd, CList<long> rt)
        {
            for (var b = rt?.First(); b != null; b = b.Next())
                nd += obs[b.value()]?.Needs(this) ?? CTree<long, bool>.Empty;
            return nd;
        }
        /// <summary>
        /// During Parsing
        /// </summary>
        /// <param name="ic"></param>
        /// <param name="xp"></param>
        /// <returns></returns>
        internal DBObject? Get(Ident ic, Domain xp)
        {
            DBObject? v = null;
            var (l1, l2) = Lookup(ic);
            if (l1 is QlValue s0 && l2 is null)
                v = s0;
            else v = Lookup(ic.ident) as Domain;
            if (v != null)
            {
                if (v.domain is Domain dv && !xp.CanTakeValueOf(dv))
                    throw new DBException("42000", ic);
                if (v.defpos >= Transaction.HeapStart)
                    for (var f = obs[v.from] as RowSet; f != null;)
                    {
                        for (var b = f.matching[v.defpos]?.First(); b != null; b = b.Next())
                            if (obs[b.key()] is QlValue mv && mv.defpos < Transaction.HeapStart)
                                return mv;
                        var ff = f;
                        f = obs[f.from] as RowSet;
                        if (f == ff)
                            break;
                    }
            }
            return v;
        }
        internal void CheckRemote(string url, string etag)
        {
            var rq = new HttpRequestMessage(HttpMethod.Head, url);
            rq.Headers.Add("UserAgent", "Pyrrho " + PyrrhoStart.Version[1]);
            var cr = (user?.name ?? "") + ":";
            var d = Convert.ToBase64String(Encoding.UTF8.GetBytes(cr));
            rq.Headers.Add("UseDefaultCredentials", "false");
            rq.Headers.Add("Authorization", "Basic " + d);
            rq.Headers.Add("If-Match", etag);
            var rs = PyrrhoStart.htc.Send(rq);
            if (rs.StatusCode == HttpStatusCode.OK)
            {
                var e = rs.Headers.ETag?.ToString() ?? "";
                if (e != "\"\"" && e != etag)
                    throw new DBException("40082");
            }
            else
            {
                throw new DBException("40082", url);
            }
        }
        internal long GetPos()
        {
            if (db == null)
                return -1L;
            switch (parse)
            {
                case ExecuteStatus.Parse:
                case ExecuteStatus.Compile:
                    {
                        var r = db.nextStmt;
                        db += (Database.NextStmt, r + 1);
                        return r;
                    }
                default: return db.nextPos;
            }
        }
        internal long NewObject()
        {
            if (db is not Transaction)
                return -1L;
            var r = db.nextPos;
            db += (Database.NextPos, r + 1);
            return r;
        }
        internal long GetUid()
        {
            if (db == null)
                return -1L;
            if (parse==ExecuteStatus.Parse || parse==ExecuteStatus.Compile)
            {
                var r = db.nextStmt;
                db += (Database.NextStmt, r + 1);
                return r;
            }
            else
                return nextHeap++;
        }
        internal long GetUid(int n)
        {
            long r;
            if (db == null)
                return -1L;
            if (parse==ExecuteStatus.Parse || parse==ExecuteStatus.Compile)
            {
                r = db.nextStmt;
                db += (Database.NextStmt, r + n);
                return r;
            }
            else
            {
                r = nextHeap;
                nextHeap += n;
                return r;
            }
        }
        internal long GetPrevUid()
        {
            if (db == null)
                return -1L;
            return (parse==ExecuteStatus.Parse || parse==ExecuteStatus.Compile)?
                db.nextStmt - 1:  nextHeap - 1;
        }
        internal int _DepthV(long? p, int d)
        {
            if (p is not long q || d < 0)
                return d;
            return (obs[q] is DBObject ob) ? Math.Max(ob.depth + 1, d) : d;
        }
        internal int _DepthLl(CList<long>? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = _DepthV(b.value(), d);
            return d;
        }
        internal int _DepthLll(CList<(long,long)>? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = Math.Max(_DepthV(b.value().Item1, d), _DepthV(b.value().Item2, d));
            return d;
        }
        internal int _DepthLLl(CList<CList<long>>?t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = _DepthLl(b.value(), d);
            return d;
        }
        internal int _DepthTUb(CTree<UpdateAssignment, bool>? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
            {
                var u = b.key();
                d = _DepthV(u.val, _DepthV(u.vbl, d));
            }
            return d;
        }
        internal int _DepthBPVX<X>(BList<(long, X)>? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
            {
                var u = b.value().Item1;
                d = _DepthV(u, d);
            }
            return d;
        }
        internal int _DepthBPXV<X>(BList<(X, long)>? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
            {
                var u = b.value().Item2;
                d = _DepthV(u, d);
            }
            return d;
        }
        internal int _DepthBPVV(BList<(long, long)>? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
            {
                var (u, v) = b.value();
                d = _DepthV(u, _DepthV(v, d));
            }
            return d;
        }
        internal int _DepthTil(CTree<int, long> t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = _DepthV(b.value(), d);
            return d;
        }
        internal int _DepthTVX<X>(BTree<long, X> t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = _DepthV(b.key(), d);
            return d;
        }
        internal static int _DepthBO(BList<QlValue> t, int d)
        {
            for (var b = t.First(); b != null; b = b.Next())
                d = Math.Max(b.value().depth + 1, d);
            return d;
        }
        internal int _DepthTXV<V>(CTree<V, long> t, int d) where V : IComparable
        {
            for (var b = t.First(); b != null; b = b.Next())
                d = _DepthV(b.value(), d);
            return d;
        }
        internal static int _DepthTDb(CTree<Domain, bool> t, int d)
        {
            for (var b = t.First(); b != null; b = b.Next())
                d = Math.Max(b.key().depth + 1, d);
            return d;
        }
        internal int _DepthTVBt(BTree<long, BList<TypedValue>> t, int d)
        {
            for (var b = t.First(); b != null; b = b.Next())
                d = _DepthV(b.key(), d);
            return d;
        }
        internal int _DepthTVD(CTree<long, Domain>? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = _DepthV(b.key(), Math.Max(b.value().depth + 1, d));
            return d;
        }
        internal int _DepthTVV(CTree<long, long>? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = _DepthV(b.key(), _DepthV(b.value(), d));
            return d;
        }
        internal int _DepthTsl(Names? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                if (b.value().Item2 is long p)
                    d = _DepthV(p, d);
            return d;
        }
        internal int _DepthTlPiD(BTree<long,(int,Domain)> tg, int d)
        {
            for (var b = tg?.First(); b != null; b = b.Next())
            {
                var (i, dm) = b.value();
                if (db.objects[b.key()] is Table et)
                    d = Math.Max(et.depth, d);
                d = Math.Max(dm.depth, d);
            }
            return d;
        }
        internal static int _DepthLT<T>(CList<T> s, int d) where T : TypedValue
        {
            for (var b = s.First(); b != null; b = b.Next())
                if (b.value() is TypedValue v)
                    d = Math.Max(v.dataType.depth + 1, d);
            return d;
        }
        internal static int _DepthLPlT<T>(Domain dm, BList<(long,T)> s, int d) where T : TypedValue
        {
            for (var b = s.First(); b != null; b = b.Next())
                if (b.value().Item2 is TypedValue v && v.dataType.defpos!=dm.defpos)
                    d = Math.Max(v.dataType.depth + 1, d);
            return d;
        }
        internal int _DepthTTilTlb(CTree<CTree<int,long>, CTree<long, bool>> t, int d)
        {
            var db = 0;
            for (var b = t?.First(); b != null; b = b.Next())
            {
                for (var c = b.key().First(); c != null; c = c.Next())
                    if (obs[c.value()]?.depth is int dc && dc > db)
                        db = dc;
                for (var c = b.value().First(); c != null; c = c.Next())
                    if (obs[c.key()]?.depth is int dc && dc > db)
                        db = dc;;
            }
            return db+1;
        }
        internal int _DepthTVTVb(CTree<long, CTree<long, bool>>? t, int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = _DepthTVX(b.value(), _DepthV(b.key(), d));
            return d;
        }
        internal int _DepthTlTDD(CTree<long,CTree<Domain,Domain>>t,int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = Math.Max(_DepthTDD(b.value(),d)+1, d);
            return d;
        }
        internal int _DepthTDD(CTree<Domain,Domain>t,int d)
        {
            for (var b = t?.First(); b != null; b = b.Next())
                d = Math.Max(b.key().depth,Math.Max(b.value().depth, d));
            return d;
        }
        internal BTree<long, QlValue> Map(CTree<int,long> s)
        {
            var r = BTree<long, QlValue>.Empty;
            for (var b = s.First(); b != null; b = b.Next())
                if (b.value() is long p && obs[p] is QlValue sp)
                    r += (p, sp);
            return r;
        }
        internal static bool HasItem(CList<long> rt, long p)
        {
            for (var b = rt.First(); b != null; b = b.Next())
                if (b.value() == p)
                    return true;
            return false;
        }
        internal virtual void AddValue(DBObject s, TypedValue tv)
        {
            if (tv is Cursor)
                Console.WriteLine("AddValue??");
            s.Set(this, tv);
        }
        internal DBObject? Add(Physical ph)
        {
            if (ph == null || db == null)
                throw new DBException("42105").Add(Qlx.DATABASE);
            if (PyrrhoStart.DebugMode && db is Transaction)
                Console.WriteLine(ph.ToString());
            return db.Add(this, ph);
        }
        // Restore the database to its state before the installation of a given Physical
        // see GraphInsertStatement
        internal void BackTo(Physical ph)
        {
            db = ph.db;
        }
        /// <summary>
        /// Add the framing objects without relocation, but taking account of their depths.
        /// This avoids the simpler cx.obs+= which ignores depths issues.
        /// </summary>
        /// <param name="fr"></param>
        internal void Add(Framing fr)
        {
            for (var b = fr.obs.First(); b != null; b = b.Next())
                Add(b.value());
        }
        internal void AddPost(string u, string tn, string s, string us, long vp, PTrigger.TrigType tp)
        {
            if (db is Transaction tr)
            {
                for (var b = tr.physicals.Last(); b != null; b = b.Previous())
                    if (b.value() is Physical ph)
                        switch (ph.type)
                        {
                            case Physical.Type.PTransaction:
                                goto ins;
                            case Physical.Type.Post:
                                {
                                    var p = (Post)ph;
                                    if (p.url == u && p.target == tn && p.user == us && vp == p._vw)
                                    {
                                        p.sql += ("," + s);
                                        return;
                                    }
                                    goto ins;
                                }
                        }
                    ins:
                Add(new Post(u, tn, s, us, vp, tp, db.nextPos, this));
            }
        }
        internal DBObject Add(DBObject ob)
        {
            if (obs[ob.defpos] is DBObject nb && nb.dbg>=ob.dbg)
                return nb;
            if (obs[ob.defpos] is DBObject oo && oo.depth != ob.depth)
                if (depths[oo.depth] is ObTree de)
                    depths += (oo.depth, de - ob.defpos);
            if (ob.defpos != -1L && obs[ob.defpos]?.dbg!=ob.dbg) 
                _Add(ob);
            db += ob;
            if (ob.defpos >= Transaction.HeapStart)
                done += (ob.defpos, ob);
            if (ob is Executable e)
                exec = e;
            return ob;
        }
        internal (Context,DBObject) Add(DBObject ob,TMetadata md)
        {
            return ob.Add(this,md);
        }
        internal void AddObs(Table tb)
        {
            if (!obs.Contains(tb.defpos))
            {
                Add(tb);
                if (tb is UDType ut)
                {
                    for (var b = ut.super.First(); b != null; b = b.Next())
                        if (b.key() is Table su)
                            AddObs(su);
                    for (var b = ut.subtypes.First(); b != null; b = b.Next())
                        if (db.objects[b.key()] is Table st)
                            AddObs(st);
                    for (var b = ut.methods.First(); b != null; b = b.Next())
                        if (!obs.Contains(b.key()) && db.objects[b.key()] is DBObject ob)
                            Add(ob);
                }
            }
            Add(tb.framing); // outside the if() as tb itself might already be there
        }
        /// <summary>
        /// Add an object to the database/transaction 
        /// </summary>
        /// <param name="ob"></param>
        internal void Install(DBObject ob)
        {
            if (ob is Domain d && d.defpos>0)
            {
                if (d.kind == Qlx.REF && d.elType is Domain rd
                && (ob.defpos < Transaction.TransPos || db is Transaction))
                    db += (Database.RefTypes, db.refTypes + (rd.defpos, d.defpos));
                db += (Database.Types, db.types + (d,d.defpos));
            }
            db += ob;
            Add(ob);
            if (ob.mem.Contains(DBObject._Framing))
            {
                // For compiled objects the parser creates many identifiers with executable uids
                // during the parsing transaction.
                // But the only objects with such uids that are persistent are in framings.
                var t = ob.framing.obs.Last()?.key() ?? -1L;
                if (t > db.nextStmt)
                    db += (Database.NextStmt, t + 1);
                // (We don't care if this process leaves gaps in the uid tree)
            }
        }
        internal Context ForConstraintParse()
        {
            // Set up the information for parsing the generation rule
            // The table domain and cx.defs should contain the keymap so far defined
            var cx = new Context(this) { parse = ExecuteStatus.Compile };
            var rs = CTree<long, Domain>.Empty;
            Ident? ti = null;
     //       Table? tb = null;
            for (var b = cx.obs?.PositionAt(0); b != null; b = b.Next())
                if (role != null && b.value() is DBObject ob 
                    && ob.infos[role.defpos] is ObInfo oi && oi.name is string nm)
                {
                    var ic = new Ident(nm, b.key());
                    var dm = cx._Dom(b.key());
                    if (dm == null)
                        continue;
                    if (dm.kind == Qlx.TABLE || db.objects[dm.defpos] is Table)
                        ti = ic;
                    else if (ti != null)
                    {
                        ic = new Ident(ti, ic);
                        rs += (b.key(), dm);
                    }
                    if (ob is QlValue)
                        cx.Add(nm, ic.lp,ob);
                }
      //     if (tb != null)
      //          cx.Add(tb + (Table.TableCols, rs));
            return cx;
        }
        internal static bool Match(CTree<int,long> a, CTree<int,long> b)
        {
            return a.CompareTo(b)==0;
        }
        internal static int Compare(long? a,long? b)
        {
            if (a is long ap)
            {
                if (b is long bp)
                    return ap.CompareTo(bp);
                else return -1;
            }
            else return 1;
        }
        internal static bool CanCall(CList<Domain>m,CList<Domain>p)
        {
            var mb = m.First();
            var pb = p.First();
            for (; mb != null && pb != null; mb = mb.Next(), pb = pb.Next())
                if (!mb.value().CanTakeValueOf(pb.value()))
                    return false;
            return mb == null && pb == null;
        }
        internal Domain _Dom(long dp, params (long, object)[] xs)
        {
            var ob = (obs[dp] ?? (DBObject?)db.objects[dp]);
            var dm = ob as Domain ?? ob?.domain ?? Domain.Null;
            var m = dm.mem;
            var ch = false;
            foreach (var x in xs)
            {
                var (k, v) = x;
                m += x;
                ch = ch || dm.mem[k] == v;
            }
            if (!ch)
                return dm;
            if (dm.defpos < Transaction.Executables)
            {
                var nd = (Domain)dm.Relocate(GetUid());
                if (nd is Table ne && nd.defpos != dm.defpos)
                    ne.Fix(this);
                dm = nd;
            }
            var r = new Domain(dm.defpos, m);
            Add(r);
            return r;
        }
        internal BTree<long, object> Name(Ident n, BList<Ident> ch, BTree<long,object>? m=null)
        {
            var mm = (m ?? BTree<long, object>.Empty);
            mm += (DBObject.Infos, new BTree<long, ObInfo>(role.defpos, new ObInfo(n.ident)));
            mm += (DBObject.Definer, role.defpos);
            mm += (QlValue.Chain, ch);
            return mm + (ObInfo.Name, n.ident) + (DBObject._Ident, n);
        }
        internal DBObject _Add(DBObject ob)
        {
            if (ob.from >= 0 && !ob.Verify(this))
                throw new DBException("42112", ob);
            if (ob.defpos != -1 && obs[ob.defpos]?.dbg != ob.dbg)
            {
                ob._Add(this);
                var dp = depths[ob.depth] ?? ObTree.Empty;
                depths += (ob.depth, dp + (ob.defpos, ob));
            }
            return ob;
        }
        /// <summary>
        /// In the _Replace algorithm we need to ensure that the depths information is kept consistent.
        /// </summary>
        /// <param name="m"></param>
        /// <param name="p"></param>
        /// <param name="o"></param>
        /// <returns></returns>
        internal BTree<long,object> Add(BTree<long,object>m,long p, object o)
        {
            if (m[p] == o)
                return m;
            var md = (int)(m[DBObject._Depth] ?? 0);
            m += (DBObject._Depth, _Depth(p, o, md));
            return m + (p, o);
        }
        internal BTree<long,object> DoDepth(BTree<long,object>m)
        {
            var d = (int)(m[DBObject._Depth] ?? 0);
            for (var b = m.First(); b != null; b = b.Next())
                d = _Depth(b.key(), b.value(), d);
            return m + (DBObject._Depth, d);
        }
        internal int _Depth(long p, object o, int d)
        {
            if (o is long q)
            {
                if (obs[q] is DBObject ob && ob.depth >= d)
                    d = ob.depth + 1;
            }
            else
                d = p switch
                {
                    HandlerStatement.Action => Math.Max(((HandlerStatement)o).depth, d),
                    Domain.Aggs => _DepthTVX((CTree<long, bool>)o, d),
                    SqlValueArray._Array => _DepthLl((CList<long>)o, d),
                    RowSet.Assig => _DepthTUb((CTree<UpdateAssignment, bool>)o, d),
                    SqlCall.Parms => _DepthLl((CList<long>)o, d),
                    SqlCaseSimple.Cases => _DepthBPVV((BList<(long, long)>)o, d),
                    Domain.DefaultRowValues => _DepthTVX((CTree<long, TypedValue>)o, d),
                    ConditionalStatement.Else => _DepthLl((CList<long>)o, d),
                    ConditionalStatement.Elsif => _DepthLl((CList<long>)o, d),
                    ExplicitRowSet.ExplRows => _DepthBPVX((BList<(long, TRow)>)o, d),
                    RowSet.Filter => _DepthTVX((CTree<long, TypedValue>)o, d),
                    SqlFunction.Filter => _DepthTVX((CTree<long, bool>)o, d),
                    RowSet.Groupings => _DepthLl((CList<long>)o, d),
                    RowSet.GroupIds => _DepthTVD((CTree<long, Domain>)o, d),
                    RowSet.Having => _DepthTVX((CTree<long, bool>)o, d),
                    Table.Indexes => _DepthTTilTlb((CTree<CTree<int,long>, CTree<long, bool>>)o, d),
                    RowSet.ISMap => _DepthTVV((CTree<long, long>)o, d),
                    JoinRowSet.JoinCond => _DepthTVX((CTree<long, bool>)o, d),
              //      JoinRowSet.JoinUsing => _DepthTVV((CTree<long, long>)o, d),
                    GetDiagnostics.List => _DepthTVX((CTree<long, Qlx>)o, d),
                    MultipleAssignment.List => _DepthLl((CList<long>)o, d),
                    RowSet._Matches => _DepthTVX((CTree<long, TypedValue>)o, d),
                    RowSet.Matching => _DepthTVTVb((CTree<long, CTree<long, bool>>)o, d),
                    Grouping.Members => _DepthTVX((CTree<long, int>)o, d),
                    ObInfo._Names => _DepthTsl((Names)o, d),
                    RestView.NamesMap => _DepthTVX((CTree<long, string>)o, d),
            //        Domain.NodeTypes => _DepthTDb((CTree<Domain, bool>)o, d),
                    JoinRowSet.OnCond => _DepthTVV((CTree<long, long>)o, d),
                    FetchStatement.Outs => _DepthLl((CList<long>)o, d),
                    PreparedStatement.QMarks => _DepthLl((CList<long>)o, d),
                    SelectRowSet.RdCols => _DepthTVX((CTree<long, bool>)o, d),
                    RowSet.Referenced => _DepthTVX((CTree<long, bool>)o, d),
             //       Table.RefIndexes => _DepthTlTDD((CTree<long,CTree<Domain,Domain>>)o,d),
                    Domain.Representation => _DepthTVD((CTree<long, Domain>)o, d),
                    RowSet.RestRowSetSources => _DepthTVX((CTree<long, bool>)o, d),
                    Domain.RowType => _DepthTil((CTree<int,long>)o, d),
                    SignalStatement.SetList => _DepthTXV((CTree<Qlx,long>)o, d),
                    GroupSpecification.Sets => _DepthLl((CList<long>)o, d),
                    RowSet.SIMap => _DepthTXV((CTree<long, long>)o, d),
                    SqlRowSet.SqlRows => _DepthLl((CList<long>)o, d),
                    InstanceRowSet.SRowType => _DepthTil((CTree<int,long>)o, d),
                    NestedStatement.Stms => _DepthLl((CList<long>)o, d),
                    ForwardReference.Subs => _DepthTVX((CTree<long, bool>)o, d),
                    ConditionalStatement.Then => Math.Max(((Executable)o).depth,d),
                    Domain._Operands => _DepthTDb((CTree<Domain, bool>)o, d),
                    RestRowSetUsing.UsingCols => _DepthLl((CList<long>)o, d),
                    RowSet.UsingOperands => _DepthTVV((CTree<long, long>)o, d),
                    QlValue.Val => Math.Max(((QlValue)o).depth, d),
                    AssignmentStatement.Vbl => Math.Max(((AssignmentStatement)o).depth, d),
                    WhileStatement.What => _DepthLl((CList<long>)o, d),
                    SimpleCaseStatement.Whens => _DepthLl((CList<long>)o, d),
                    RowSet._Where => _DepthTVX((CTree<long, bool>)o, d),
                    QuantifiedPredicate.Vals => _DepthLl((CList<long>)o, d),
                    MatchStatement.MatchList => _DepthLl((CList<long>)o, d),
                    MatchStatement.Truncating => _DepthTlPiD((BTree<long, (int, Domain)>)o, d),
                    GqlMatch.MatchPatterns => _DepthLl((CList<long>)o, d),
                    MatchPattern.MatchExps => _DepthLl((CList<long>)o, d),
                    _ => Math.Max(d, 1)
                };
            return d;
        }
        internal void _Remove(long dp)
        {
            obs -= dp;
            for (var b = depths.First(); b != null; b = b.Next())
                if (b.value() is ObTree ot)
                    depths += (b.key(), ot - dp);
        }
        internal void Replace(DBObject was, DBObject now)
        {
            if (!now.Verify(this))
                throw new DBException("42112", now);
            if (now is Table ne && was.defpos != now.defpos)
                ne.Fix(this);
            _Add(now);
            ATree<int, (DBObject, DBObject)> a = todo;
            ATree<int, (DBObject, DBObject)>.Add(ref a, 0, (was, now));
            todo = (BList<(DBObject, DBObject)>)a;
            if (!replacing)
                while (todo.Length > 0)
                {
                    replacing = true;
                    var (w, n) = todo[0];
                    todo -= 0;
                    var ob = _Ob(w.defpos);
                    if (ob == null)
                        Console.WriteLine("Replace target removed: " + w.ToString());
                    else
                        DoReplace(w, n);
                }
            replacing = false;
        }
        internal void Later(long dp,BTree<long,object> mm)
        {
            var lm = forApply[dp] ?? BList<BTree<long, object>>.Empty;
            forApply += (dp, lm + mm);
        }
        internal void NowTry()
        {
            if (replacing || undefined != CTree<long, long>.Empty)
                return;
            for (var b = forApply.First(); b != null; b = b.Next())
            {
                if (obs[b.key()] is not RowSet rs)
                    throw new DBException("42000","NowTry");
                for (var c = b.value().First(); c != null; c = c.Next())
                    if (c.value() is BTree<long, object> cm)
                        rs = (RowSet)Add(rs.Apply(cm, this));
            }
            forApply = BTree<long, BList<BTree<long, object>>>.Empty;
        }
        /// <summary>
        /// Update the query processing context in a cascade to implement a single replacement!
        /// </summary>
        /// <param name="was"></param>
        /// <param name="now"></param>
        void DoReplace(DBObject was, DBObject now)
        {
            if (db == null)
                return;
            done = new ObTree(now.defpos, now);
            if (was.defpos != now.defpos)
                done += (was.defpos, now);
            // scan by depth to perform the replacement
            var ldpos = db.length;
            var excframing = parse==ExecuteStatus.Compile &&
                (was.defpos < Transaction.Executables || was.defpos >= Transaction.HeapStart);
            for (var b = depths.First(); b != null; b = b.Next())
                if (b.value() is ObTree bv)
                {
                    for (var c = bv.PositionAt(ldpos); c != null; c = c.Next())
                    {
                        var k = c.key();
                        if (excframing && k >= Transaction.Executables
                            && k < Transaction.HeapStart)
                            continue;
                        if (c.value() is DBObject op)
                        {
                            if (done[op.defpos] is DBObject oq && op.dbg != oq.dbg)
                            {
                                if (oq.depth != k)
                                    bv -= op.defpos;
                                op = oq;
                            }
                            var cv = op.Replace(this, was, now); // may update done
                            if (cv != op)
                                bv += (k, cv);
                        }
                    }
                    for (var c = forReview.First(); c != null; c = c.Next())
                    {
                        var k = c.key();
                        if (obs[k]?.depth != b.key())
                            continue;
                        if ((done[k] ?? obs[k]) is DBObject nv)
                        {
                            var nk = nv.defpos;
                            if (k != nk)
                            {
                                forReview -= k;
                                forReview += (nk, c.value());
                            }
                        }
                    }
                    if (bv != b.value())
                        depths += (b.key(), bv);
                }
            for (var b = done.First(); b != null; b = b.Next())
                if (b.value() is DBObject ob)
                    obs += (b.key(), ob); // depths??
            defs = ApplyDone(defs);
            names = ApplyDone(names);
            for (var b=forApply.First();b is not null;b=b.Next())
            {
                var ls = BList<BTree<long, object>>.Empty;
                for (var c = b.value().First(); c != null; c = c.Next())
                    ls += Replaced(c.value());
                forApply += (b.key(), ls);
            }
            if (was.defpos != now.defpos && ((was.defpos>=Transaction.TransPos  && was.defpos < Transaction.Executables)
                || was.defpos >= Transaction.HeapStart))
                _Remove(was.defpos);
        }
        internal long ObReplace(long dp, DBObject was, DBObject now)
        {
            if (dp < Transaction.TransPos || !obs.Contains(dp))
                return dp;
            if (done[dp] is DBObject nb)
                return nb.defpos;
            if (obs[dp] == null)
                throw new PEException("PE111");
            return obs[dp]?.Replace(this, was, now)?.defpos ??
                throw new PEException("PE111");
        }
        internal long Replaced(long p)
        {
            return (done[p] is DBObject ob) ? ob.defpos : p;
        }
        internal CTree<K, long> Replaced<K>(CTree<K, long> ms) where K : IComparable
        {
            for (var b = ms.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    var m = Replaced(p);
                    if (m != p)
                        ms += (b.key(), m);
                }
            return ms;
        }
        internal CTree<long, V> Replaced<V>(CTree<long, V> ms) where V : IComparable
        {
            for (var b = ms.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var m = Replaced(k);
                if (m != k)
                    ms = ms-k + (m, b.value());
            }
            return ms;
        }
        internal CTree<CTree<int, long>, Domain> ReplacedTTilD(CTree<CTree<int, long>, Domain> xs)
        {
            for (var b = xs.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = ReplacedTil(k);
                var nv = (Domain)b.value().Fix(this);
                if (k.CompareTo(nk) != 0 || nv!=b.value())
                    xs = xs - k + (nk, nv);
            }
            return xs;
        }
        internal CTree<CTree<int, long>, CTree<long, bool>> ReplacedTTilTlb(CTree<CTree<int,long>, CTree<long, bool>> xs)
        {
            for (var b = xs.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nk = ReplacedTil(k);
                var nv = ReplacedTlb(v);
                if (k.CompareTo(nk) != 0 || v.CompareTo(nv) != 0)
                    xs = xs - k + (nk, nv);
            }
            return xs;
        }
        internal CList<long> ReplacedLl(CList<long> ks)
        {
            var r = CList<long>.Empty;
            var ch = false;
            for (var b = ks.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    var np = done[p]?.defpos ?? p;
                    ch = ch || p != np;
                    r += np;
                }
            return ch ? r : ks;
        }
        internal CList<CList<long>> ReplacedLLl(CList<CList<long>> ks)
        {
            var r = CList<CList<long>>.Empty;
            var ch = false;
            for (var b = ks.First(); b != null; b = b.Next())
                if (b.value() is CList<long> p)
                {
                    var np = ReplacedLl(p);
                    ch = ch || p != np;
                    r += np;
                }
            return ch ? r : ks;
        }
        internal CTree<long, TypedValue> ReplacedTlV(CTree<long, TypedValue> vt)
        {
            for (var b = vt.First(); b != null; b = b.Next())
                if (b.value() is TypedValue v)
                {
                    var k = b.key();
                    var p = Replaced(k);
                    var nv = v.Replaced(this);
                    if (p != b.key() || nv != v)
                        vt = vt-k + (p, nv);
                }
            return vt;
        }
        internal CTree<Qlx, TypedValue> ReplacedTQV(CTree<Qlx, TypedValue> vt)
        {
            for (var b = vt.First(); b != null; b = b.Next())
                if (b.value() is TypedValue v)
                {
                    var k = b.key();
                    var nv = v.Replaced(this);
                    if (nv != v)
                       vt += (k, nv);
                }
            return vt;
        }
        internal CTree<long, bool> ReplacedTlb(CTree<long, bool> wh)
        {
            for (var b = wh.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = done[k]?.defpos ?? k;
                if (k != nk)
                    wh = wh -k + (nk, b.value());
            }
            return wh;
        }
        internal BTree<long,TableRow> ReplacedTlR(BTree<long,TableRow>rs)
        {
            for (var b = rs.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = done[k]?.defpos ?? k;
                var tr = b.value();
                var np = Replaced(tr.tabledefpos);
                var tb = db.objects[tr.tabledefpos] as Table ?? throw new PEException("PE71701");
                var nr = new TableRow(tr,np,tr.ser, ReplacedTlV(tr.vals)); 
                if (k!=nk || b.value() != nr)
                   rs = rs - k + (k, nr);
            }
            return rs;
        }
        internal CTree<long, Domain> ReplacedTlD(CTree<long, Domain> rs)
        {
            for (var b = rs.First(); b != null; b = b.Next())
                if (b.value() is Domain od)
                {
                    var k = b.key();
                    var p = Replaced(k);
                    var d = od.Replaced(this);
                    if (p != k || d != b.value())
                        rs = rs -k + (p, d);
                }
            return rs;
        }
        internal CTree<Domain, bool> ReplacedTDb(CTree<Domain, bool> ts)
        {
            for (var b = ts.First(); b != null; b = b.Next())
            {
                var d = b.key();
                var nd = d.Replaced(this);
                if (d != nd)
                    ts = ts - d + (nd, b.value());
            }
            return ts;
        }
        internal CTree<long, CTree<long, bool>> ReplacedTTllb(CTree<long, CTree<long, bool>> ma)
        {
            for (var b = ma.First(); b != null; b = b.Next())
                if (b.value() is CTree<long, bool> c)
                {
                    var k = b.key();
                    var p = Replaced(k);
                    var v = ReplacedTlb(c);
                    if (p != k || v != b.value())
                        ma = ma -k + (p, v);
                }
            return ma;
        }
        internal CTree<int, long> ReplacedTil(CTree<int, long> wh)
        {
            for (var b = wh.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    var k = b.key();
                    var np = done[p]?.defpos ?? p;
                    if (p != np)
                        wh += (k, np);
                }
            return wh;
        }
        internal CTree<long, long> ReplacedTll(CTree<long, long> wh)
        {
            for (var b = wh.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    var k = b.key();
                    var nk = done[k]?.defpos ?? k;
                    var np = done[p]?.defpos ?? p;
                    if(k != nk || p != np)
                    wh = wh -k +(nk, np);
                }
            return wh;
        }
        internal CTree<UpdateAssignment, bool> ReplacedTUb(CTree<UpdateAssignment, bool> us)
        {
            for (var b = us.First(); b != null; b = b.Next())
            {
                var ua = b.key();
                if (done.Contains(ua.val) || done.Contains(ua.vbl))
                    ua = new UpdateAssignment(Replaced(ua.vbl), Replaced(ua.val));
                if (ua != b.key())
                    us = us -b.key() +(ua, true);
            }
            return us;
        }
        internal BList<(long, long)> ReplacedBll(BList<(long, long)> ds)
        {
            var r = BList<(long, long)>.Empty;
            var ch = false;
            for (var b = ds.First(); b != null; b = b.Next())
            {
                var (v, p) = b.value();
                var nv = Replaced(v);
                var np = Replaced(p);
                ch = ch || nv != v || np != p;
                r += (nv, np);
            }
            return ch ? r : ds;
        }
        internal BTree<long, BList<TypedValue>> ReplacedTlBV(BTree<long, BList<TypedValue>> t)
        {
            for (var b = t.First(); b != null; b = b.Next())
                if (b.value() is BList<TypedValue> v)
                {
                    var k = b.key();
                    var nk = Replaced(k);
                    var nv = ReplacedBV(v);
                    if (nk != k || nv != v)
                        t = t - k + (nk, nv);
                }
            return t;
        }
        internal BList<TypedValue> ReplacedBV(BList<TypedValue> vs)
        {
            var r = BList<TypedValue>.Empty;
            var ch = false;
            for (var b = vs.First(); b != null; b = b.Next())
                if (b.value() is TypedValue v)
                {
                    var nv = v.Replaced(this);
                    ch = ch || nv != v;
                    r += nv;
                }
            return ch ? r : vs;
        }
        internal BList<(long, TRow)> ReplacedBlT(BList<(long, TRow)> rs)
        {
            var s = BList<(long, TRow)>.Empty;
            var ch = false;
            for (var b = rs.First(); b != null; b = b.Next())
            {
                var (p, q) = b.value();
                var nq = (TRow)q.Replaced(this);
                ch = ch || q != nq;
                s += (p, nq);
            }
            return ch ? s : rs;
        }
        internal Names ReplacedTsl(Names wh)
        {
            var r = Names.Empty;
            var ch = false;
            for (var b = wh.First(); b != null; b = b.Next())
            {
                var (ap,p) = b.value();
                var k = b.key();
                var nb = done[p];
                var nk = nb?.alias ?? k;
                var np = nb?.defpos ?? p;
                ch = ch || p != np || k != nk;
                r += (nk,(ap,np));
            }
            return ch ? r : wh;
        }
        internal CTree<long, string> ReplacedTls(CTree<long, string> wh)
        {
            for (var b = wh.First(); b != null; b = b.Next())
                if (b.key() is long p)
                {
                    var k = b.value();
                    var nb = done[p];
                    var nk = nb?.alias ?? k;
                    var np = nb?.defpos ?? p;
                    if (p != np || k != nk)
                        wh = wh - p  + (np, nk);
                }
            return wh;
        }
        internal CTree<long, TypedValue> ReplaceTlT(CTree<long, TypedValue> wh,
            DBObject so, DBObject sv)
        {
            for (var b = wh.First(); b != null; b = b.Next())
                if (b.value() is TypedValue v)
                {
                    var k = b.key();
                    var nk = done[k]?.defpos ?? k;
                    var nv = v.Replace(this, so, sv);
                    if (k != nk || v != nv)
                        wh = wh - k + (nk, nv);
                }
            return wh;
        }
        internal static CTree<int, long> ShallowReplace(CTree<int, long> fl, long was, long now)
        {
            for (var b = fl.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                if (v == was)
                    fl += (k, now);
                else
                    fl += (k, v);
            }
            return fl;
        }
        internal CTree<long,TypedValue> ShallowReplace(CTree<long, TypedValue> fl,long was,long now)
        {
            for (var b=fl.First();b!=null;b=b.Next())
            {
                var k = b.key();
                if (k == was)
                {
                    fl -= k;
                    k = now;
                }
                var v = b.value().ShallowReplace(this, was, now);
                if (k != b.key() || v != b.value())
                    fl += (k, v);
            }
            return fl;
        }
        internal CTree<Domain, bool> ShallowReplace(CTree<Domain, bool> fl, long was, long now)
        {
            var r = CTree<Domain, bool>.Empty;
            for (var b = fl.First(); b != null; b = b.Next())
                r += ((Domain)b.key().ShallowReplace(this,was,now),true);
            return r;
        }
        /// <summary>
        /// drop was if present in representation
        /// </summary>
        /// <param name="rs"></param>
        /// <param name="was"></param>
        /// <param name="now"></param>
        /// <returns></returns>
        internal CTree<long, Domain> ShallowReplace(CTree<long, Domain> rs, long was, long now)
        {
            for (var b = rs.First(); b != null; b = b.Next())
            {
                var k = b.key();
                if (k == was)
                {
                    rs -= k;
                    if (_Ob(now) is not TableColumn tc)
                        throw new PEException("PE106101");
                    rs += (now, tc.domain);
                    continue;
                }
                var v = (Domain)b.value().ShallowReplace(this, was, now);
                if (v != b.value())
                    rs += (k, v);
            }
            return rs;
        }
        internal static CTree<long, bool> ShallowReplace(CTree<long, bool> ag, long was, long now)
        {
            for (var b = ag.First(); b != null; b = b.Next())
                if (b.key() == was)
                {
                    ag -= was;
                    ag += (now, true);
                }
            return ag;
        }
        internal static CList<long> ShallowReplace(CList<long> rt, long was, long now)
        {
            var r = CList<long>.Empty;
            var ch = false;
            for (var b = rt.First(); b != null; b = b.Next())
                if (b.value() == was)
                {
                    ch = true;
                    r += now;
                }
                else
                    r += b.value();
            return ch ? r : rt;
        }
        BTree<long, bool> RestRowSets(long p)
        {
            var r = BTree<long, bool>.Empty;
            if (obs[p] is RowSet rs)
            {
                if (rs is RestRowSet)
                    r += (p, true);
                else
                    for (var b = rs.Sources(this).First(); b != null; b = b.Next())
                        r += RestRowSets(b.key());
            }
            return r;
        }
        /// <summary>
        /// Propagate prepared statement parameters into their referencing TypedValues
        /// </summary>
        internal void QParams()
        {
            for (var b = obs.PositionAt(Transaction.HeapStart); b != null; b = b.Next())
                if (b.value() is DBObject ob)
                    Add(ob.QParams(this));
        }
        internal CTree<long, TypedValue> QParams(CTree<long, TypedValue> f)
        {
            var r = CTree<long, TypedValue>.Empty;
            var ch = false;
            for (var b = f.First(); b != null; b = b.Next())
            {
                var v = b.value();
                if (v is TQParam tq)
                {
                    ch = true;
                    v = values[tq.qid] ?? TNull.Value;
                }
                r += (b.key(), v);
            }
            return ch ? r : f;
        }
        internal DBObject _Replace(long dp, DBObject was, DBObject now)
        {
            if (done[dp] is Domain ob)
                return ob;
            return (_Ob(dp)?.Replace(this, was, now)
                ?? throw new PEException("PE629"));
        }
        /// <summary>
        /// Important for this design (v7.1): 
        /// Per-role DBObject metadata is kept in the cx.obs list and not transmitted to db.objects.
        /// Any updates to such details etc can only be committed via PMetadata physicals.
        /// PMetadata is string-based: the details for the definer are unpacked on PMetadata.Install
        /// object infos updated for definer only when PMetadata and other ownerRole-modifying physicals are Installed
        /// and a snapshot copied to (resp deleted from) another role when a Grant (resp Revoke) is Installed
        /// </summary>
        /// <param name="dp"></param>
        /// <returns></returns>
        internal DBObject? _Ob(long dp)
        {
            if (dp == -1L)
                return null;
            if ((done[dp] ?? obs[dp]) is DBObject ob)
                return ob;
            if ((db.objects[dp]??db.objects[Fix(dp)]) is not DBObject o)
                return null;
            o += (DBObject._Depth, _Depth(0, o, 0));
            if (o.infos[role.defpos] is ObInfo oi)
                o = o + (ObInfo._Metadata, oi.metadata)
                    + (ObInfo.Name,oi.name??"") + (ObInfo._Names,oi.names)
                    + (ObInfo.ConstraintNames,oi.constraintNames)
                    + (ObInfo.Defs,oi.defs) + (ObInfo.Inverts,oi.inverts)
                    + (ObInfo.MethodInfos,oi.methodInfos)
                    + (ObInfo.SchemaKey,oi.schemaKey)
                    + (ObInfo.Privilege,(o.definer==role.defpos)?Grant.AllPrivileges:oi.priv);
            return Add(o);
        }
        internal DBObject? _Od(long dp)
        {
            return db.objects[dp] as DBObject ?? obs[dp];
        }
        /// <summary>
        /// Support for cx.Replace(was,now,m) during Parsing.
        /// Update a separate tree of properties accordingly.
        /// We don't worry about _Depth because that will be fixed in 
        /// the main Replace implementation, Apply, constructors etc.
        /// </summary>
        /// <param name="m">A tree of properties</param>
        /// <returns>The updated tree</returns>
        internal BTree<long, object> Replaced(BTree<long, object> m)
        {
            var r = BTree<long, object>.Empty;
            for (var b = m.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                if (v is not null)
                    switch (k)
                    {
                        case HandlerStatement.Action: v = Replaced((long)v); break;
                        case Level3.Index.Adapter: v = Replaced((long)v); break;
                        case Domain.Aggs: v = ReplacedTlb((CTree<long, bool>)v); break;
                        case SqlValueArray._Array: v = ReplacedLl((CList<long>)v); break;
                        case SqlSelectArray.ArrayValuedQE: v = Replaced((long)v); break;
                        case RowSet.Assig: v = ReplacedTUb((CTree<UpdateAssignment, bool>)v); break;
                        case Procedure.Body: v = Replaced((long)v); break;
                        case CallStatement.Call: v = Replaced((long)v); break;
                        case SqlCaseSimple.CaseElse: v = Replaced((long)v); break;
                        case SqlCaseSimple.Cases: v = ReplacedBll((BList<(long, long)>)v); break;
                        case WhenPart.Cond: v = Replaced((long)v); break;
                        case ForStatement.CountCol: v = Replaced((long)v); break;
                        case Check.Condition: v = Replaced((long)v); break;
                        case FetchStatement.Cursor: v = Replaced((long)v); break;
                        case RowSet._Data: v = Replaced((long)v); break;
                        case Domain.DefaultRowValues: v = ReplacedTlV((CTree<long, TypedValue>)v); break;
                        case SqlTreatExpr._Diff: v = Replaced((BTree<long,object>)v); break;
                        case ConditionalStatement.Else: v = ReplacedLl((CList<long>)v); break;
                        case ConditionalStatement.Elsif: v = ReplacedLl((CList<long>)v); break;
                        case LikePredicate.Escape: v = Replaced((long)v); break;
                        case ExplicitRowSet.ExplRows: v = ReplacedBlT((BList<(long, TRow)>)v); break;
                        case RowSet.Filter: v = ReplacedTlV((CTree<long, TypedValue>)v); break;
                        case SqlFunction.Filter: v = ReplacedTlb((CTree<long, bool>)v); break;
                        case RowSet.Group: v = Replaced((long)v); break;
                        case RowSet.Groupings: v = ReplacedLl((CList<long>)v); break;
                        case RowSet.GroupIds: v = ReplacedTlD((CTree<long, Domain>)v); break;
                        case RowSet.Having: v = ReplacedTlb((CTree<long, bool>)v); break;
                        case QuantifiedPredicate.High: v = Replaced((long)v); break;
                        case Table.Indexes: v = ReplacedTTilTlb((CTree<CTree<int, long>, CTree<long, bool>>)v); break;
                        case LocalVariableDec.Init: v = Replaced((long)v); break;
                        case SqlInsert.InsCols: v = ReplacedLl((CList<long>)v); break;
                        case Procedure.Inverse: v = Replaced((long)v); break;
                        case RowSet.ISMap: v = ReplacedTll((CTree<long, long>)v); break;
                        case JoinRowSet.JFirst: v = Replaced((long)v); break;
                        case JoinRowSet.JoinCond: v = ReplacedTlb((CTree<long, bool>)v); break;
                //        case JoinRowSet.JoinUsing: v = ReplacedTll((CTree<long, long>)v); break;
                        case JoinRowSet.JSecond: v = Replaced((long)v); break;
                        case Level3.Index.Keys: v = ((Domain)v).Replaced(this); break;
                        case RowSet.KeysList: v = ReplacedTTilD((CTree<CTree<int, long>, Domain>)v); break;
                //        case GqlNode._Label: v = ((DBObject)v).Replaced(this); break;
                        case CompositeRowSet._Left: v = Replaced((long)v); break;
                        case QlValue.Left: v = Replaced((long)v); break;
                        case MemberPredicate.Lhs: v = Replaced((long)v); break;
                        case GetDiagnostics.List: v = Replaced((CTree<long, Qlx>)v); break;
                        case MultipleAssignment.List: v = ReplacedLl((CList<long>)v); break;
                        case QuantifiedPredicate.Low: v = Replaced((long)v); break;
                        case RowSet._Matches: v = ReplacedTlV((CTree<long, TypedValue>)v); break;
                        case RowSet.Matching: v = ReplacedTTllb((CTree<long, CTree<long, bool>>)v); break;
                        case Grouping.Members: v = Replaced((CTree<long, int>)v); break;
                        case ObInfo._Metadata: v = ((TMetadata)v).Replaced(this); break;
                        case ObInfo._Names: v = ReplacedTsl((Names)v); break;
                        case RestView.NamesMap: v = ReplacedTls((CTree<long,string>)v); break;
                        case NullPredicate.NVal: v = Replaced((long)v); break;
                        case JoinRowSet.OnCond: v = ReplacedTll((CTree<long, long>)v); break;
                        case SqlFunction.Op1: v = Replaced((long)v); break;
                        case SqlFunction.Op2: v = Replaced((long)v); break;
                        case SimpleCaseStatement._Operand: v = Replaced((long)v); break;
                        case RowSet._Operands: v = ReplacedTlb((CTree<long, bool>)v); break;
                        case WindowSpecification.Order: v = ((Domain)v).Replaced(this); break;
                        case Domain.OrderFunc: v = Replaced((long)v); break;
                        case FetchStatement.Outs: v = ReplacedLl((CList<long>)v); break;
                        case SqlCall.Parms: v = ReplacedLl((CList<long>)v); break;
                        case Procedure.Params: v = ReplacedLl((CList<long>)v); break;
                        case WindowSpecification.PartitionType: v = ((Domain)v).Replaced(this); break;
                        //    case RowSet.Periods:        v = Replaced
                        case SqlCall.ProcDefPos: v = Replaced((long)v); break;
                        case PreparedStatement.QMarks: v = ReplacedLl((CList<long>)v); break;
                        case SelectRowSet.RdCols: v = ReplacedTlb((CTree<long, bool>)v); break;
                        case Table.RefCols: v = ReplacedTlb((CTree<long, bool>)v); break;
                        case RowSet.Referenced: v = ReplacedTlb((CTree<long, bool>)v); break;
                        case Domain.Representation: v = ReplacedTlD((CTree<long, Domain>)v); break;
                        case RowSet.RestRowSetSources: v = ReplacedTlb((CTree<long, bool>)v); break;
                        case RestRowSetUsing.RestTemplate: v = Replaced((long)v); break;
                        case ReturnStatement.Ret: v = Replaced((long)v); break;
                        case MultipleAssignment.Rhs: v = Replaced((long)v); break;
                        case CompositeRowSet._Right: v = Replaced((long)v); break;
                        case QlValue.Right: v = Replaced((long)v); break;
                        case RowSet.RowOrder: v = ((Domain)v).Replaced(this); break;
                        case Domain.RowType: v = ReplacedTil((CTree<int,long>)v); break;
                        case RowSet.RSTargets: v = ReplacedTll((CTree<long, long>)v); break;
                        case SqlDefaultConstructor.Sce: v = Replaced((long)v); break;
                        case ConditionalStatement.Search: v = Replaced((long)v); break;
                        case ForSelectStatement.Sel: v = Replaced((long)v); break;
                        case QuantifiedPredicate._Select: v = Replaced((long)v); break;
                        case SignalStatement.SetList: v = Replaced((CTree<Qlx, long>)v); break;
                        case GroupSpecification.Sets: v = ReplacedLl((CList<long>)v); break;
                        case RowSet.SIMap: v = ReplacedTll((CTree<long, long>)v); break;
                        case RowSet._Source: v = Replaced((long)v); break;
                        case SqlCursor.Spec: v = Replaced((long)v); break;
                        case SqlRowSet.SqlRows: v = ReplacedLl((CList<long>)v); break;
                        case InstanceRowSet.SRowType: v = ReplacedTil((CTree<int,long>)v); break;
                        case NestedStatement.Stms: v = ReplacedLl((CList<long>)v); break;
                        case QlValue.Sub: v = Replaced((long)v); break;
                        case SqlValueList.Svs: v = Replaced((long)v); break;
                        case Level3.Index.TableDefPos: v = Replaced((long)v); break;
                        case Table.TableRows: v = ReplacedTlR((BTree<long, TableRow>)v); break;
                        case RowSet.Target: v = Replaced((long)v); break;
                        case ConditionalStatement.Then: v = ((Executable)v).Replaced(this); break;
                        case SqlTreatExpr.TreatExpr: v = Replaced((long)v); break;
                        case QueryStatement.Result: v = Replaced((long)v); break;
                        case Domain._Operands: v = ReplacedTDb((CTree<Domain, bool>)v); break;
                        case RestRowSetUsing.UrlCol: v = Replaced((long)v); break;
                        case RestRowSetUsing.UsingCols: v = ReplacedLl((CList<long>)v); break;
                        case RowSet.UsingOperands: v = ReplacedTll((CTree<long, long>)v); break;
                        case AssignmentStatement.Vbl: v = Replaced((long)v); break;
                        case WhileStatement.What: v = Replaced((long)v); break;
                        case SimpleCaseStatement.Whens: v = ReplacedLl((CList<long>)v); break;
                        case FetchStatement.Where: v = Replaced((long)v); break;
                        case RowSet._Where: v = ReplacedTlb((CTree<long, bool>)v); break;
                        case WindowSpecification.WQuery: v = Replaced((long)v); break;
                        case QlValue.Val: v = Replaced((long)v); break;
                        case QuantifiedPredicate.Vals: v = ReplacedLl((CList<long>)v); break;
                        case SqlInsert.Value: v = Replaced((long)v); break;
                        case SelectRowSet.ValueSelect: v = Replaced((long)v); break;
                        case SqlCall.Var: v = Replaced((long)v); break;
                        case SqlFunction.Window: v = Replaced((long)v); break;
                        case SqlFunction.WindowId: v = Replaced((long)v); break;
                        default: break;
                    }
                if (v is not null)
                    r += (k, v);
            }
            return r;
        }
        /* This may be clever? but I don't think we have an opportunity to use it
        // invariant depth(ob)==depth(Fix(ob))
        internal void Fix()
        {
            var ndepths = BTree<int, ObTree>.Empty;
            for (var b = depths.First(); b != null; b = b.Next())
            {
                var nd = b.value();
                for (var c = nd.First(); c != null; c = c.Next())
                {
                    var p = c.key();
                    var np = Fix(p);
                    if (c.value() is DBObject ob) {
                        if (done[p] is DBObject od && od != ob)
                            nd += (np, od);
                        else
                        {
                            var nb = ob.New(np,Fix(ob.mem));
                            done += (p, nb);
                            nd += (np, nb);
                            obs += (np, nb);
                        }
                    }
                }
            }
        } */
        internal long Fix(long dp)
        {
            // Take care about Relocate on Commit
            if (parse == ExecuteStatus.Commit && dp > Transaction.TransPos
                && !uids.Contains(dp))
                undefined += (dp, (int)undefined.Count);
            // This is needed for Commit and for ppos->instance
            if (uids[dp] is long ep && ep != 0L)
                return ep;
            if (done[dp] is DBObject no)
                return no.defpos;
            if (dp < Transaction.TransPos || db == null)
                return dp;
            // See notes in SourceIntro 3.4.2
            var r = dp;
            if (parse==ExecuteStatus.Obey)
            {
                if (instDFirst > 0 && dp > instSFirst
                    && dp <= instSLast)
                    r = dp - instSFirst + instDFirst;
                if (r >= nextHeap)
                    nextHeap = r + 1;
            }
            else
            {
                if (instDFirst > 0 && dp > instSFirst
                        && dp <= instSLast)
                {
                    r = dp - instSFirst + instDFirst;
                    if (r >= db.nextStmt)
                        db += (Database.NextStmt, r + 1);
                }
                else
                    r = done[dp]?.defpos ?? dp;
            }
            if (dp != r && !done.Contains(r) && obs[dp] is DBObject o)
            {
                done += (r, new Dummy(r));
                o = (DBObject)o.Fix(this);
                done += (r, o);
            }
            return r;
        }
        internal BTree<long,object> Fix(BTree<long,object> m, long w = -1L)
        {
            var r = BTree<long, object>.Empty;
            for (var b = m.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                if (v is not null)
                    switch (k)
                    {
                        case HandlerStatement.Action: v = Fix((long)v); break;
                        case Level3.Index.Adapter: v = Fix((long)v); break;
                        case GqlNode.After: v = FixTGq(v); break;
                        case RowSet.AggDomain: v = ((Domain)v).Fix(this); break;
                        case Domain.Aggs: v = FixTlb((CTree<long, bool>)v); break;
                        case Domain._Operands: v = FixTDb((CTree<Domain, bool>)v); break;
                        case SqlValueArray._Array: v = FixLl((CList<long>)v); break;
                        case SqlSelectArray.ArrayValuedQE: v = Fix((long)v); break;
                        case RowSet.Assig: v = FixTUb((CTree<UpdateAssignment, bool>)v); break;
                        case GqlNode.Before: v = FixTGq(v); break;
                        case Procedure.Body: v = Fix((long)v); break;
                        case BindingRowSet.Builder: v = Fix((long)v); break;
                        case CallStatement.Call: v = Fix((long)v); break;
                        case SqlCaseSimple.CaseElse: v = Fix((long)v); break;
                        case SqlCaseSimple.Cases: v = FixBll((BList<(long, long)>)v); break;
                        case Role.Catalog: v = FixTsl((CTree<string, long>)v); break;
                        case TableColumn.Checks: v = FixTlb((CTree<long, bool>)v); break;
                        case TransitionTable.ColIds: v = FixLl((CList<long>)v); break;
                        case Domain.ColRefs: v = FixTlTlb((CTree<long,CTree<long,bool>>)v); break;
                        case BindingRowSet.ColTypes: v = FixTlTDi((CTree<long, CTree<Domain, int>>)v); break;
                        case TableColumn.ColumnDefault: v = Fix((long)v); break;
                        case WhenPart.Cond: v = Fix((long)v); break;
                        case Check.Condition: v = Fix((long)v); break;
  //                      case TableColumn.Connectors: v = FixTDV((CTree<Domain,TConnector>)v); break;
                        case GqlEdge.Connects: v = FixTCl((CTree<TConnector, long>)v); break;
                        case ObInfo.ConstraintNames: v = FixTsl((CTree<string, long>)v); break;
                        case Domain.Constraints: v= FixTlb((CTree<long,bool>)v); break;
                        case ForStatement.CountCol: v = Fix((long)v); break;
                        case RowSet._CountStar: v = Fix((long)v); break;
                        case FetchStatement.Cursor: v = Fix((long)v); break;
                        case TransitionTableRowSet.Data: v = FixTlR((BTree<long, TableRow>)v); break;
                        case RowSet._Data: v = Fix((long)v); break;
                        case Role.DBObjects: v = FixTsl((CTree<string,long>)v); break;
                        case Domain.Default: v = ((TypedValue)v).Fix(this); break;
                        case Domain.DefaultRowValues: v = FixTlV((CTree<long, TypedValue>)v); break;
                        case TransitionRowSet.Defaults: v = FixTlV((CTree<long, TypedValue>)v); break;
                        case DBObject.Definer: v = Fix((long)v); break;
                        case DBObject.Defpos: v = Fix((long)v); break;
                        case ObInfo.Defs: v = FixTlN((BTree<long, Names>)v); break;
                        case Transaction.Diagnostics: v = FixTqV((BTree<Qlx, TypedValue>)v); break;
                        case SqlTreatExpr._Diff: v = Fix((BTree<long, object>)v, w); break;
                        case WindowBound.Distance: v = ((TypedValue)v).Fix(this); break;
                        case DocArrayRowSet.Docs: v = FixBQ((BList<QlValue>)v); break;
                        case GqlNode.DocValue: v = FixTsQ((CTree<string, QlValue>)v); break;
                        case DBObject._Domain: v = ((Domain)v).Fix(this); break;
                        case Domain.Element: v = ((Domain)v).Fix(this); break;
                        case SqlValueSet.Elements: v = FixLl((CList<long>)v); break;
                        case ConditionalStatement.Else: v = (Executable)((Executable)v).Fix(this); break;
                        case ConditionalStatement.Elsif: v = FixLl((CList<long>)v); break;
                        case PeriodDef.EndCol: v = Fix((long)v); break;
                        case LikePredicate.Escape: v = Fix((long)v); break;
                        case ExplicitRowSet.ExplRows: v = FixBlT((BList<(long, TRow)>)v); break;
                        case RowSet.Filter: v = FixTlV((CTree<long, TypedValue>)v); break;
                        case SqlFunction.Filter: v = FixTlb((CTree<long, bool>)v); break;
                        case SqlInsert.ForNode: v = Fix((long)v); break;
                        case DBObject._From: v = Fix((long)v); break;
                        case GraphInsertStatement.GraphExps: v = FixBO((BList<ObTree>)v); break;
                        case RowSet.Group: v = Fix((long)v); break;
                        case RowSet.GroupCols: v = ((Domain)v).Fix(this); break;
                        case RowSet.Groupings: v = FixLl((CList<long>)v); break;
                        case RowSet.GroupIds: v = FixTlD((CTree<long, Domain>)v); break;
                        case Grouping.Groups: v = FixLg((CList<Grouping>)v); break;
                        case RowSet.Having: v = FixTlb((CTree<long, bool>)v); break;
                        case DBObject.HavingDom: v = ((Domain)v).Fix(this); break;
                        case QuantifiedPredicate.High: v = Fix((long)v); break;
                        case WindowSpecification._High: v = ((WindowBound)v).Fix(this); break;
                        case GqlNode.IdValue: v = Fix((long)v); break;
                        case DBObject._Ident: v = ((Ident)v).Fix(this); break;
                        case TableRowSet._Index: v = Fix((long)v); break;
                        case Table.Indexes: v = FixTTilTlb((CTree<CTree<int,long>, CTree<long, bool>>)v); break;
                        case DBObject.Infos: v = Fix((BTree<long, ObInfo>)v); break;
                        case LocalVariableDec.Init: v = Fix((long)v); break;
                        case SqlInsert.InsCols: v = ((Domain)v).Fix(this); break;
                        case Procedure.Inverse: v = Fix((long)v); break;
                        case ObInfo.Inverts: v = Fix((long)v); break;
                        case RowSet.ISMap: v = FixTll((CTree<long, long>)v); break;
                        case JoinRowSet.JFirst: v = Fix((long)v); break;
                        case JoinRowSet.JoinCond: v = FixTlb((CTree<long, bool>)v); break;
              //          case Database.JoinedTypes: v = FixTlTDb((CTree<long, CTree<Domain, bool>>)v); break;
              //          case JoinRowSet.JoinUsing: v = FixTll((CTree<long, long>)v); break;
                        case JoinRowSet.JSecond: v = Fix((long)v); break;
                        case TableColumn.KeyMap: v = FixTil((CTree<int,long>)v); break;
                        case Level3.Index.Keys: v = ((Domain)v).Fix(this); break;
                        case RowSet.KeysList: v = FixTTilD((CTree<CTree<int, long>, Domain>)v); break;
                        case QlValue.Left: v = Fix((long)v); break;
                        case CompositeRowSet._Left: v = Fix((long)v); break;
                        case Database.Levels: v = FixTLl((CTree<Level, long>)v); break;
                        case Database.LevelUids: v = FixTlL((CTree<long,Level>)v); break;
                        case MemberPredicate.Lhs: v = Fix((long)v); break;
                        case MultipleAssignment.LhsType: v = ((Domain)v).Fix(this); break;
                        case GetDiagnostics.List: v = Fix((CTree<long, Qlx>)v); break;
                        case MultipleAssignment.List: v = FixLl((CList<long>)v); break;
                        case QuantifiedPredicate.Low: v = Fix((long)v); break;
                        case WindowSpecification._Low: v = Fix((long)v); break;
                        case TransitionTableRowSet._Map: v = FixTll((CTree<long, long>)v); break;
                        case GqlMatch.MatchPatterns: v = FixLl((CList<long>)v); break;
                        case RowSet._Matches: v = FixTlV((CTree<long, TypedValue>)v); break;
                        case MatchPattern.MatchExps: v = FixLl((CList<long>)v); break;
                        case RowSet.Matching: v = FixTTllb((CTree<long, CTree<long, bool>>)v); break;
                        case MatchStatement.MatchList: v = FixLl((CList<long>)v); break;
                        case Grouping.Members: v = Fix((CTree<long, int>)v); break;
                        case ObInfo._Metadata: v = ((TMetadata)v).Fix(this); break;
                        case ObInfo.Model: v = FixTsTql((CTree<string,CTree<Qlx,long>>)v); break;
                        case WindowRowSet.Multi: v = ((TMultiset)v).Fix(this); break;
                        case Table.MultiplicityIndexes: v = FixTll((CTree<long,long>)v); break;
                        case SqlValueMultiset.MultiSqlValues: v = FixLl((CList<long>)v); break;
                        case ObInfo._Names: v = ((Names)v).Fix(this); break;
                        case RestView.NamesMap: v = FixTls((CTree<long, string>)v); break;
                        case Trigger.NewRow: v = Fix((long)v); break;
                        case Trigger.NewTable: v = Fix((long)v); break;
                        case Role.NodeTypes: v = FixTsl((CTree<string, long>)v); break;
                        case NullPredicate.NVal: v = Fix((long)v); break;
                        case Trigger.OldRow: v = Fix((long)v); break;
                        case Trigger.OldTable: v = Fix((long)v); break;
                        case JoinRowSet.OnCond: v = FixTll((CTree<long, long>)v); break;
                        case SqlFunction.Op1: v = Fix((long)v); break;
                        case SqlFunction.Op2: v = Fix((long)v); break;
                        case SimpleCaseStatement._Operand: v = Fix((long)v); break;
                        case RowSet._Operands: v = FixTlb((CTree<long, bool>)v); break;
                        case WindowSpecification.Order: v = ((Domain)v).Fix(this); break;
                        case Domain.OrderFunc: v = Fix((long)v); break;
                        case RowSet.OrdSpec: v = ((Domain)v).Fix(this); break;
                        case FetchStatement.Outs: v = FixLl((CList<long>)v); break;
                        case Procedure.Params: v = ((Domain)v).Fix(this); break;
                        case SqlCall.Parms: v = FixLl((CList<long>)v); break;
                        case WindowSpecification.PartitionType: v = ((Domain)v).Fix(this); break;
                        case GqlPath.Pattern: v = FixLl((CList<long>)v); break;
                        case RowSet.Periods: v = FixTlP((BTree<long, PeriodSpec>)v); break;
                        case GqlNode.PostCon: v = ((TypedValue)v).Fix(this); break;
                        case GqlNode.PreCon: v = ((TypedValue)v).Fix(this); break;
                        case Database.Prefixes: v = FixTsl((CTree<string, long>)v); break;
                        case SqlCall.ProcDefPos: v = Fix((long)v); break;
                        case PreparedStatement.QMarks: v = FixLl((CList<long>)v); break;
                        case SelectRowSet.RdCols: v = FixTlb((CTree<long, bool>)v); break;
                        case Table.RefCols: v = FixTlb((CTree<long, bool>)v); break;
                        case RowSet.Referenced: v = FixTlb((CTree<long, bool>)v); break;
                        case GqlReference.RefersTo: v = Fix((long)v); break;
                        case TableColumn.RefTable: v = Fix((long)v); break;
                        case Database.RefTypes: v = v = FixTDl((CTree<Domain,long>)v); break;
                        case Domain.Representation: v = FixTlD((CTree<long, Domain>)v); break;
                        case RowSet.RestRowSetSources: v = FixTlb((CTree<long, bool>)v); break;
                        case RestRowSetUsing.RestTemplate: v = Fix((long)v); break;
                        case RestRowSet.RestValue: v = ((TList)v).Fix(this); break;
                        case RestRowSet._RestView: v = Fix((long)v); break;
                        case QueryStatement.Result: v = Fix((long)v); break;
                        case ReturnStatement.Ret: v = Fix((long)v); break;
                        case MultipleAssignment.Rhs: v = Fix((long)v); break;
                        case QlValue.Right: v = Fix((long)v); break;
                        case CompositeRowSet._Right: v = Fix((long)v); break;
                        case TransitionTableRowSet.RMap: v = FixTll((CTree<long, long>)v); break;
                        case Database.Roles: v = FixTsl((CTree<string, long>)v); break;
                        case RowSet.RowOrder: v = ((Domain)v).Fix(this); break;
                        case SqlRowArray._Rows: v = FixLl((CList<long>)v); break;
                        case RowSet._Rows: v = FixLR((CList<TRow>)v); break;
                        case Domain.RowType: v = FixTil((CTree<int, long>)v); break;
                        case RowSet.RSTargets: v = FixTll((CTree<long, long>)v); break;
                        case SqlDefaultConstructor.Sce: v = Fix((long)v); break;
                        case ConditionalStatement.Search: v = Fix((long)v); break;
                        case ForSelectStatement.Sel: v = Fix((long)v); break;
                        case QuantifiedPredicate._Select: v = Fix((long)v); break;
                        case SignalStatement.SetList: v = Fix((CTree<Qlx, long>)v); break;
                        case GroupSpecification.Sets: v = FixLl((CList<long>)v); break;
                        case RowSet.SIMap: v = FixTll((CTree<long, long>)v); break;
                        case TableRowSet.SingleNode: v = Fix((long)v); break;
                        case TrivialRowSet.Singleton: v = ((TRow)v).Fix(this); break;
                        case RowSet._Source: v = Fix((long)v); break;
                        case SqlCursor.Spec: v = Fix((long)v); break;
                        case QlInstance.SPos: v = Fix((long)v); break;
                        case SqlRowSet.SqlRows: v = FixLl((CList<long>)v); break;
                        case InstanceRowSet.SRowType: v = FixTil((CTree<int, long>)v); break;
                        case PeriodDef.StartCol: v = Fix((long)v); break;
                        case NestedStatement.Stms: v = FixLl((CList<long>)v); break;
                        case QlValue.Sub: v = Fix((long)v); break;
                        case ForwardReference.Subs: v = FixTlb((CTree<long, bool>)v); break;
                        case Domain.Subtypes: v = FixTlb((CTree<long, bool>)v); break;
                        case Database.Suffixes: v = FixTsl((CTree<string, long>)v); break;
                        case SqlValueList.Svs: v = Fix((long)v); break;
                        case Table.SystemPS: v = Fix((long)v); break;
                        case TableColumn._Table: v = Fix((long)v); break;
                        case Table.TableChecks: v = FixTlb((CTree<long, bool>)v); break;
                        case Level3.Index.TableDefPos: v = Fix((long)v); break;
                        case ProcRowSet.TableResult: v = ((TList)v).Fix(this); break;
                    //    case Table.TableRows: v = FixTlR((BTree<long, TableRow>)v); break; !!!!!
                        case RowSet.Target: v = Fix((long)v); break;
                        case ConditionalStatement.Then: v = (Executable)(((Executable)v).Fix(this)); break;
                        case SqlTreatExpr.TreatExpr: v = Fix((long)v); break;
                        case TransitionTable.Trig: v = Fix((long)v); break;
                        case Table.Triggers: v = FixTTElb((CTree<PTrigger.TrigType, CTree<long, bool>>)v); break;
                        case Trigger.TrigPpos: v = Fix((long)v); break;
                        case MatchStatement.Truncating: v = FixTlll((BTree<long, (long, long)>)v); break;
                        case Database.Types: v = FixTDl((CTree<Domain, long>)v); break;
                        case Domain.Under: v = FixTDb((CTree<Domain, bool>)v); break;
                        case Database.UnlabelledNodeTypes: v = FixTTlbl((CTree<CTree<long, bool>, long>)v); break;
                        case Trigger.UpdateCols: v = FixLl((CList<long>)v); break;
                        case RestRowSetUsing.UrlCol: v = Fix((long)v); break;
                        case Executable.UseGraph: v = Fix((long)v); break;
                        case Database.Users: v = FixTsl((CTree<string, long>)v); break;
                        case RestRowSetUsing.UsingCols: v = FixLl((CList<long>)v); break;
                        case RowSet.UsingOperands: v = FixTll((CTree<long, long>)v); break;
                        case RestView.UsingTable: v = Fix((long)v); break;
                        case RestRowSetUsing.UsingTableRowSet: v = Fix((long)v); break;
                        case QlValue.Val: v = Fix((long)v); break;
                        case SqlLiteral._Val: v = ((TypedValue)v).Fix(this); break;
                        case QuantifiedPredicate.Vals: v = FixLl((CList<long>)v); break;
                        case SqlInsert.Value: v = Fix((long)v); break;
                        case SelectRowSet.ValueSelect: v = Fix((long)v); break;
                        case Executable.ValueType: v = ((Domain)v).Fix(this); break;
                        case SqlCall.Var: v = Fix((long)v); break;
                        case AssignmentStatement.Vbl: v = Fix((long)v); break;
                        case View.ViewResult: v = Fix((long)v); break;
                        case WhileStatement.What: v = Fix((long)v); break;
                        case SimpleCaseStatement.Whens: v = FixLl((CList<long>)v); break;
                        case FetchStatement.Where: v = Fix((long)v); break;
                        case RowSet._Where: v = FixTlb((CTree<long, bool>)v); break;
                        case SqlFunction.Window: v = Fix((long)v); break;
                        case WindowRowSet.Window: v = Fix((long)v); break;
                        case SqlFunction.WindowId: v = Fix((long)v); break;
                        case QlValueQuery.Worker: v = Fix ((long)v); break;
                        case WindowSpecification.WQuery: v = Fix((long)v); break;
                        default: break;
                    }
                if (v is not null)
                    r += (k, v);
            }
            return r;
        }

        private object FixTTlbl(CTree<CTree<long, bool>, long> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = FixTlb(k);
                var v = b.value();
                var nv = Fix(v);
                if (k != nk || v!=nv)
                    ps = ps - k + (nk, nv);
            }
            return ps;
        }

        private object FixTlll(BTree<long, (long, long)> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = Fix(k);
                var (v,w) = b.value();
                var nv = Fix(v);
                var nw = Fix(w);
                if (k != nk || v!=nv || w!=nw)
                    ps = ps - k + (nk, (nv,nw));
            }
            return ps;
        }

        private CList<TRow> FixLR(CList<TRow> ps)
        {
            var r = CList<TRow>.Empty;
            var ch = false;
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nv = (TRow)v.Fix(this);
                if (v != nv)
                    ch = true;
                r += nv;
            }
            return ch ? r : ps;
        }

        private CTree<long,Level> FixTlL(CTree<long, Level> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = Fix(k);
                var v = b.value();
                if (k != nk)
                    ps = ps -k + (nk, v);
            }
            return ps;
        }
        private CTree<Level,long> FixTLl(CTree<Level, long> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nv = Fix(v);
                if (v != nv)
                    ps += (k, nv);
            }
            return ps;
        }

        private CList<Grouping> FixLg(CList<Grouping> ps)
        {
            var r = CList<Grouping>.Empty;
            var ch = false;
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nv = (Grouping)v.Fix(this);
                if (v != nv)
                    ch = true;
                r += nv;
            }
            return ch?r:ps;
        }
        private object FixTsQ(CTree<string, QlValue> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nv = (QlValue)v.Fix(this);
                if (v != nv)
                    ps += (k, nv);
            }
            return ps;
        }

        private object FixBQ(BList<QlValue> vs)
        {
            var r = BList<QlValue>.Empty;
            for (var b=vs.First();b!=null;b=b.Next())
            {
                var v = b.value();
                var nv = (QlValue)v.Fix(this);
                r += nv;
            }
            return r;
        }

        private object FixBO(BList<ObTree> ol)
        {
            var r = BList<ObTree>.Empty;
            for (var b=ol.First();b!=null;b=b.Next())
            {
                var s = ObTree.Empty;
                for (var c=b.value().First();c!=null;c=c.Next())
                    s += (Fix(c.key()), (DBObject)c.value().Fix(this));
                r += s;
            }
            return r;
        }

        private object FixTqV(BTree<Qlx, TypedValue> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nv = v.Fix(this);
                if (v != nv)
                    ps += (k, nv);
            }
            return ps;
        }

        private object FixTCl(CTree<TConnector, long> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nk = k.Fix(this);
                var nv = Fix(v);
                if (k != nk || v != nv)
                    ps = ps - k + (nk, nv);
            }
            return ps;
        }

        private object FixTlTDi(CTree<long, CTree<Domain, int>> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nk = Fix(k);
                var nv = FixTDi(v);
                if (k != nk || v != nv)
                    ps = ps - k + (nk, nv);
            }
            return ps;
        }

        private CTree<Domain, int> FixTDi(CTree<Domain, int> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nk = (Domain)k.Fix(this);
                if (k != nk)
                    ps = ps - k + (nk, v);
            }
            return ps;
        }

        private object FixTDl(CTree<Domain, long> ps)
        {
            for (var b = ps.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nk = (Domain)k.Fix(this);
                var nv = Fix(v);
                if (k != nk || v != nv)
                    ps = ps - k + (nk, nv);
            }
            return ps;
        }

        private object FixTsl(CTree<string, long> ns)
        {
            for (var b = ns.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                if (v is long p)
                    ns += (k, Fix(p));
            }
            return ns;
        }

        private BTree<long,PeriodSpec> FixTlP(BTree<long, PeriodSpec> ps)
        {
            for (var b=ps.First();b!=null;b=b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nk = Fix(k);
                var nv = v.Fix(this);
                if (k != nk || v != nv)
                    ps = ps - k + (nk, nv);
            }    
            return ps;
        }

        internal void AddDefs(long ap,Domain dm)
        {
            names += (dm.NameFor(this), (ap,dm.defpos));
            if (dm.infos[role.defpos] is ObInfo di)
            {
                for (var b = dm.rowType.First(); b != null; b = b.Next())
                    if (db.objects[b.value()] is Domain cd)
                        AddDefs(ap,cd);
                defs += (dm.defpos, di.names);
            }
        }
        internal void AddCatalog(string cn,TypedValue v)
        {
            if (v is TNull || role.catalog[cn] == v)
                return; 
            var ro = role;
            var ca = ro.catalog;
            if (ca != CTree<string, TypedValue>.Empty)
            {
                var ix = cn.LastIndexOf('/');
                var lf = "";
                var rg = cn;
                if (ix > 0)
                {
                    lf = cn[0..ix];
                    rg = cn[ix..];
                }
                var w = AddCatalog(lf, rg, v) ?? throw new DBException("42000", cn, v);
                ca += (lf, w);
            }
            ca += (cn, v);
            ro += (Role.Catalog, ca);
            db += ro;
        }
        /// <summary>
        /// We have been asked to enter lf/rg in the Catalog for object v.
        /// rg does not contain /
        /// lf may be empty: if not, we should prefix by cx.path/
        /// (cx.path should begin with /)
        /// Then if catalog[lf] is w, w should be a suitable parent for v
        /// Return w += (rg,v) 
        /// </summary>
        /// <param name="lf"></param>
        /// <param name="rg"></param>
        /// <param name="v"></param>
        TypedValue AddCatalog(string lf, string rg, TypedValue v)
        {
            if (lf == "")
                lf = schema?.path??throw new DBException("42107",lf);
            if (lf == "" || rg == "") throw new DBException("42107", lf, rg);
            var w = role.catalog[lf];
            if (w is TDirectory d && v is TSchema s)
                return d + (rg, s);
            else if (w is TSchema ws && v is TGraphType t)
                return ws + (rg, t);
            else if (w is TGraphType h && v is TGraph g)
                return h + (rg, g);
            else if (w is TGraph wg && v is TChar e)
            {
                var ee = nextHeap;
                var psr = new Parser(this, new Ident(e.ToString(), nextHeap++));
                psr.ParseExpectation(new BTree<long,object>(ee,wg)); // check syntax only
                nextHeap = ee;
                return e;
            }
            return TNull.Value;
        }
        /// <summary>
        ///  NOTE: We no longer try ensure that keymap all have different names
        ///  in any UDType subType/superType hierarchy, merely that our keymap
        ///  do not conflict with those of a direct or indirect supertype.
        ///  
        /// As a valueType of Alter Type we need to merge two TableColumns. We can't use the Replace machinery
        /// above since everyting will have depth 1. So we need a new set of transformers.
        /// These are called ShallowReplace because that is what they do on DBObjects.
        /// We do rely on Domains with keymap all having positive uids, and no forward column references
        /// However, DBObjects frequently have embedded Domains with later defpos so we do all Domains first.
        /// The algorithm traverses all database objects with defpos>=0 in sequence. 
        /// All transformed objects are guaranteed to have unchanged defpos.
        /// As of v7 it seems to be true that these conditions ensure no stackoverflow (?)
        /// </summary>
        /// <param name="was">A TableColumn uid</param>
        /// <param name="now">A TableColumn uid guaranteed less than was</param>
        internal bool MergeColumn(long was, long now)
        {
            var od = db;
            for (var b = db.objects.PositionAt(0L); b != null; b = b.Next())
                if (b.value() is Domain d && d.kind!=Qlx.Null)
                {
                    var nb = (DBObject)d.ShallowReplace(this, was, now);
                    if (nb != d)
                        db += (b.key(), nb);
                }
            for (var b = db.objects.PositionAt(0L);b!=null;b=b.Next())
                if (b.value() is DBObject ob && ob is not Domain)
                {
                    var nb = (DBObject)ob.ShallowReplace(this, was, now);
                    if (nb != ob)
                        db += (b.key(), nb);
                }
            return db != od;
        }
        internal void DefineForward(string? n)
        {
            if (n == null)
                return;
            if (Lookup(n) is ForwardReference fr)
            {
                for (var b = fr.subs.First(); b != null; b = b.Next())
                    if (obs[b.key()] is DBObject ob && ob.chain is BList<Ident> ch)
                    {
                        var nc = BList<Ident>.Empty;
                        for (var c = ch.First(); c != null; c = c.Next())
                            if (c.value().ident != n)
                                nc += c.value();
                        obs += (ob.defpos, ob + (DBObject.Chain, nc));
                    }
                obs -= fr.defpos;
            }
        }
        internal void DefineStructures(Table? ob,RowSet rs)
        {
            if (ob == null)
                return;
            if (ob.infos[role.defpos] is ObInfo ti)
                for (var b = ti.names.First(); b != null; b = b.Next())
                    if (Lookup(b.key()) is ForwardReference fr
                            && b.value().Item2 is long dp
                            && ob.representation[dp] is UDType)
                    {
                        for (var c = fr.subs.First(); c != null; c = c.Next())
                            if (obs[c.key()] is QlValue sv && sv.name is string nm)
                                Replace(sv, new SqlField(sv.defpos, nm, -1, dp, sv.domain, ob.defpos));
                        obs -= fr.defpos;
                    }
        }
        internal void Add(string name,long ap,DBObject ob)
        {
            if (name == null)
                return;
            if (ob is QlInstance qv && db.objects[qv.sPos] is TableColumn tc && tc.hide)
                return;
            names += (name, (ap,ob.defpos));
            var ns = (ob.defpos >= Transaction.TransPos) ? ob.names : ob.infos[role.defpos]?.names;
            if (ns?.Count > 0 && !defs.Contains(ob.defpos))
                defs += (ob.defpos, ns);
        }
        internal void Add(Names ns)
        {
            for (var b = ns.First(); b != null; b = b.Next())
                if (_Ob(b.value().Item2) is DBObject ob && !names.Contains(b.key()))
                    Add(b.key(), b.value().Item1,ob);
        }
        internal void AddParams(Procedure pr)
        {
            if (role != null && pr.infos[role.defpos] is ObInfo oi && oi.name != null)
            {
                var pi = new Ident(oi.name, 0); 
                for (var b = pr.ins.First(); b != null; b = b.Next())
                    if (b.value() is long p && obs[p] is FormalParameter pp) {
                        var pn = new Ident(pp.NameFor(this), 0);
                        names += (pp.NameFor(this), (pn.lp,pp.defpos));
                        values += (p, TNull.Value); // for KnownBy
                        Add(pp);
                    }
                names += (oi.name, (0L,pr.defpos));
                defs += (pr.defpos, names-oi.name);
            }
        }
        internal Table? FindTable(string s)
        {
            var p = role.nodeTypes[s];
            if (p == 0)
                p = role.edgeTypes[s];
            if (p == 0)
                p = role.dbobjects[s];
            return _Ob(p) as Table;
        }
        internal Table? FindOrCreateTable(string s)
        {
            if (FindTable(s) is Table t) return t;
            var pt = new PTable(s, Domain.TableType, db.nextPos, this);
            return (Table?)Add(pt);
        }
        internal string? NameFor(long p)
        {
            string? s = null;
            var ob = _Ob(p);
            if (ob is not null)
                s = ob.infos[role.defpos]?.name ??
                    (string?)ob.mem[DBObject._Alias] ??
                    (string?)ob.mem[ObInfo.Name];
            if (s != null && s != "")
                return s;
            for (var b = names.First(); b != null; b = b.Next())
                if (b.value().Item2 == p)
                    return b.key();
            return s;
        }
        internal Grant.Privilege Priv(long p)
        {
            return (_Ob(p) is DBObject ob && ob.infos[role.defpos] is ObInfo oi) ?
                oi.priv : Grant.Privilege.NoPrivilege;
        }
        /// <summary>
        /// If there is a handler for No Data signal, raise it
        /// </summary>
        internal virtual void NoData()
        {
            // no action
        }
        /// <summary>
        /// Type information for the SQL standard Diagnostics area: 
        /// see Tables 30 and 31 of the SQL standard 
        /// </summary>
        /// <param name="w">The diagnostic identifier</param>
        /// <returns></returns>
        public static Domain InformationItemType(Qlx w)
        {
            return w switch
            {
                Qlx.COMMAND_FUNCTION_CODE => Domain.Int,
                Qlx.DYNAMIC_FUNCTION_CODE => Domain.Int,
                Qlx.NUMBER => Domain.Int,
                Qlx.ROW_COUNT => Domain.Int,
                Qlx.TRANSACTION_ACTIVE => Domain.Int,// always 1
                Qlx.TRANSACTIONS_COMMITTED => Domain.Int,
                Qlx.TRANSACTIONS_ROLLED_BACK => Domain.Int,
                Qlx.CONDITION_NUMBER => Domain.Int,
                Qlx.MESSAGE_LENGTH => Domain.Int,//derived from MESSAGE_TEXT 
                Qlx.MESSAGE_OCTET_LENGTH => Domain.Int,// derived from MESSAGE_OCTET_LENGTH
                Qlx.PARAMETER_ORDINAL_POSITION => Domain.Int,
                _ => Domain.Char,
            };
        }
        internal void CheckMetadata(long p,TypedValue v)
        {
            if (_Ob(p) is DBObject ob && ob.infos[role.defpos] is ObInfo oi)
                for (var b=oi.metadata.First();b is not null;b=b.Next())
                    switch (b.key())
                    {
                        case Qlx.MIN:
                            {
                                if (b.value().ToInt() > v.Cardinality())
                                    throw new DBException("21000");
                                break;
                            }
                        case Qlx.MAX:
                            {
                                if (b.value().ToInt() < v.Cardinality())
                                    throw new DBException("21000");
                                break;
                            }
                    }
        }
        internal void CheckMultiplicity(long p, TypedValue v)
        {
            if (_Ob(p) is DBObject ob && ob.infos[role.defpos] is ObInfo oi)
                for (var b = oi.metadata.First(); b != null; b = b.Next())
                    switch (b.key())
                    {
                        case Qlx.MINVALUE:
                            {
                                if (b.value().ToInt() > v.Cardinality())
                                    throw new DBException("21000");
                                break;
                            }
                        case Qlx.MAXVALUE:
                            {
                                if (b.value().ToInt() < v.Cardinality())
                                    throw new DBException("21000");
                                break;
                            }
                    }
        }
        internal Procedure? GetProcedure(long lp,string n,CList<Domain> a)
        {
            var proc = db.GetProcedure(n, a);
            if (proc == null)
                return null;
            if (obs[proc.defpos] is Procedure p)
                return p;
            var pi = (Procedure)proc.Instance(lp,this);
            Add(pi);
            return pi;
        }
        internal CalledActivation? GetCalledActivation()
        {
            for (var c = this; c != null; c = c.next)
                if (c is CalledActivation ac)
                    return ac;
            return null;
        }
        internal LabelledActivation GetLabelledActivation()
        {
            for (var c = this; c != null; c = c.next)
                if (c is LabelledActivation ac)
                    return ac;
            return new LabelledActivation(this,"");
        }
        public DBObject? GetObject(string n)
        {
            return role.dbobjects.Contains(n) ? _Ob(role.dbobjects[n]) : null;
        }
        internal virtual Context SlideDown()
        {
            if (next == null)
                return this;
            next.values += values;
            next.warnings += warnings;
            next.deferred += deferred;
            next.nodesDone += nodesDone;
            next.checkEdges += checkEdges;
            next.toFix += toFix;
            next.val = val;
            next.nextHeap = Math.Max(nextHeap,next.nextHeap);
            next.lastret = lastret;
            if (db != next.db)
            {
                var nd = db;
                if (db.role != next.db.role)
                    nd += (Database.Role, next.db.role);
                next.db = nd; // adopt the transaction changes done by this
            }
            return next;
        }
        internal void DoneCompileParse(Context cx)
        {
            if (cx != this)
            {
                for (var b = cx.obs.First(); b != null; b = b.Next())
                    _Add(b.value());
                db = cx.db;
            }
        }
        /// <summary>
        /// Used when changes have been made to a newly-created TableColumn
        /// </summary>
        /// <param name="pc"></param>
        /// <param name="tc"></param>
        /// <param name="nst"></param>
        /// <returns></returns>
        internal TableColumn Modify(PColumn3 pc, TableColumn tc)
        {
            var tr = (Transaction)db;
            db += (Transaction.Physicals, tr.physicals + (pc.ppos, pc));
            db += (tc.defpos, tc);
            return tc;
        }
        /// <summary>
        /// Used when changes have been made to a newly-created Table
        /// </summary>
        /// <param name="tb"></param>
        /// <param name="nst"></param>
        /// <returns></returns>
        internal Table Modify(Table tb, long nst)
        {
            var fr = new Framing(this, nst);
            tb += (DBObject._Framing, tb.framing + (Framing.Obs, tb.framing.obs + fr.obs));
            db += (tb.defpos, tb);
            Add(tb);
            return tb;
        }
        /// <summary>
        /// Used when changes have been made to a newly-created UDType.
        /// Cascade.
        /// </summary>
        /// <param name="ut"></param>
        /// <returns></returns>
        internal UDType? Modify(UDType? ut)
        {
            if (ut == null)
                return null;
            var tr = (Transaction)db;
            var m = ut.mem;
            if (tr.physicals[ut.defpos] is PType pt)
            {
                var ch = false;
                var r = CTree<Domain, bool>.Empty;
                for (var b = ut.super.First(); b != null; b = b.Next())
                    if (b.key() is UDType su && Modify(su) is Domain ns)
                    {
                        r += (ns, true);
                        ch = ch || (su != ns && ns != null);
                    }
                if (ch)
                    m += (Domain.Under, r);
                if (obs[pt.defpos] is UDType at)
                {
                    var rs = at.representation;
                    var am = at.mem;
                    for (var b = rs.First(); b != null; b = b.Next())
                    {
                        var nd = Modify(b.value() as UDType);
                        if (b.value() != nd && nd != null)
                            rs += (nd.defpos, nd);
                    }
                    if (rs != at.representation)
                        am += (Domain.Representation, rs);
                    if (at.defpos == ut.defpos)
                        am += m;
                    if (am != at.mem)
                        at = (UDType)Add(new UDType(at.defpos, am));
                    if (at.defpos == ut.defpos)
                        ut = at;
                }
            }
            return ut;
        }
        // ignore reference keymap for now
        internal Domain GroupCols(CList<long> gs, Domain dm)
        {
            var gc = CTree<long, Domain>.Empty;
            if (dm is RowSet rs)
                for (var b = gs.First(); b != null; b = b.Next())
                    if (b.value() is long p && rs != null)
                    {
                        if (obs[p] is QlValue v && v.KnownBy(this, rs))
                            gc += (p, _Dom(p));
                        if (obs[p] is Grouping gg)
                            for (var c = gg.rowType.First(); c != null; c = c.Next())
                                if (c.value() is long cp && _Ob(cp) is QlValue ce)
                                {
                                    if (dm.representation.Contains(cp) ||
                                        (rs != null && ce.KnownBy(this, rs)))
                                        gc += (cp, ce.domain);
                                    for (var d = rs?.matching.PositionAt(cp); d != null; d = d.Next())
                                        for (var e = d.value().First(); e != null; e = e.Next())
                                            if (dm.representation.Contains(e.key()))
                                                gc += (cp, ce.domain);
                                }
                    }
            var rt = CTree<int,long>.Empty;
            var i = 0;
            for (var b = gc.First(); b != null; b = b.Next(),i++)
                rt += (i,b.key());
            return (rt==CTree<int,long>.Empty)?Domain.Row:new Domain(-1L, this, Qlx.ROW, gc, rt);
        }
        internal Domain GroupCols(CTree<int,long> gs, Domain dm)
        {
            var gc = CTree<long, Domain>.Empty;
            if (dm is RowSet rs)
                for (var b = gs.First(); b != null; b = b.Next())
                    if (b.value() is long p && rs != null)
                    {
                        if (obs[p] is QlValue v && v.KnownBy(this, rs))
                            gc += (p, _Dom(p));
                        if (obs[p] is Grouping gg)
                            for (var c = gg.rowType.First(); c != null; c = c.Next())
                                if (c.value() is long cp && _Ob(cp) is QlValue ce)
                                {
                                    if (dm.representation.Contains(cp) ||
                                        (rs != null && ce.KnownBy(this, rs)))
                                        gc += (cp, ce.domain);
                                    for (var d = rs?.matching.PositionAt(cp); d != null; d = d.Next())
                                        for (var e = d.value().First(); e != null; e = e.Next())
                                            if (dm.representation.Contains(e.key()))
                                                gc += (cp, ce.domain);
                                }
                    }
            var rt = CTree<int, long>.Empty;
            var i = 0;
            for (var b = gc.First(); b != null; b = b.Next(), i++)
                rt += (i, b.key());
            return (rt == CTree<int, long>.Empty) ? Domain.Row : new Domain(-1L, this, Qlx.ROW, gc, rt);
        }
        internal long UnlabelledNodeSuper(CTree<string, bool> ps)
        {
            var rp = -1L;
            int n = 0;
            for (var b = unlabelledNodeTypesInfo.First(); b != null; b = b.Next())
            {
                var nn = 0;
                for (var c = b.key().First(); c != null; c = c.Next())
                    if (ps.Contains(c.key()))
                        nn++;
                if (nn > n && b.value() is long p)
                {
                    rp = p; n = nn;
                }
            }
            return rp;
        }
        /// <summary>
        /// Make a new TGraph whose nodes are the given by the current binding
        /// and whose scenarii are those of the current graphtype and current graph
        /// </summary>
        /// <returns></returns>
        internal TGraph CurrentGraph()
        {
            if (exec?.graph is TGraph gn)
                return gn;
       /*     {
                var ss = gn.Split('/');
                var n = ss.Length;
                TSchema? schema = null;
                var dir = role.catalog??CTree<string,TypedValue>.Empty;
                var i = 0;
                for (; dir != CTree<string, TypedValue>.Empty && i < n - 1 && ss[i] != ""; i++)
                    if (dir[ss[i]] is TSchema s)
                    {
                        dir = s.graphTypes;
                        schema = s;
                    }
                    else break;
                if (i < n - 1)
                    throw new DBException("42107", ss[i]);
                if (dir[ss[i]] is not TGraph) 
                    throw new PEException("42104");
                gn = ss[i];
                if (gn == "")
                    throw new DBException("42000","Name cannot be empty");
                if (schema == null)
                {
                    var es = graphType?._dataType.operands ?? CTree<Domain,bool>.Empty;
                    var ee = (graphType?._dataType as GraphType)?.scenarii ?? CTree<long,TypedValue>.Empty;
                    var ge = graph?.scenarii ?? CTree<long,TypedValue>.Empty;
                    for (var b = role.dbobjects.First(); b != null; b = b.Next())
                    {
                        if (db.objects[b.value()] is Domain d)
                            es += (d, true);
                        if (db.objects[b.value()] is GraphType gt)
                        {
                            ee += gt.scenarii;
                            ge += gt.scenarii;
                        }
                    }
                    var ro = role;
                    if (es != CTree<Domain, bool>.Empty || ee != CTree<long, TypedValue>.Empty)
                    {
                        var dp = GetUid();
                        if (graphType == null)
                            graphType = new TTypeSpec(dp.ToString(),new Domain(GetUid(),es),ee);
                        ro += (Role.Catalog, ro.catalog ?? CTree<string, TypedValue>.Empty + (dp.ToString(), graphType));
                        db += ro;
                    }
                    if (ge != CTree<long, TypedValue>.Empty)
                    {
                        if (graph == null)
                            graph = new TGraph(CTree<Domain,CTree<long,bool>>.Empty,gn,ge);
                        ro += (Role.Catalog, ro.catalog ?? CTree<string, TypedValue>.Empty + (gn, graph));
                        db += ro;
                    }
                }
            } */
            var nodes = CTree<Domain,CTree<long,bool>>.Empty;
            for (var c = this; c != null; c = c.next)
                for (var b = c.binding.First(); b != null; b = b.Next())
                    if (b.value() is TNode t)
                    {
                        var ts = nodes[t.dataType] ?? CTree<long, bool>.Empty;
                        nodes += (t.dataType,ts+(t.defpos, true));
                    }
            var sc = CTree<string, TypedValue>.Empty;
            if (graphType != null)
                sc += graphType.scenarii;
            if (graph != null)
                sc += graph.scenarii;
            return new TGraph(nodes,graph?.iri,sc);
        }
        // debugging
        public override string ToString()
        {
            return GetType().Name + " "+ cxid;
        }
        internal virtual Context FindCx(long c)
        {
            return this;
        }
        /// <summary>
        /// metaPending holds connection information for an edgeType that has not yet been constructed.
        /// In the meantime it is referenced by the lexpos of the GqlEdge where it first occurs.
        /// </summary>
        /// <param name="tg">The defpos that will be used for the edge type</param>
        /// <param name="dp">The node type it connects</param>
        /// <param name="cn">The name of the connection</param>
        /// <param name="tm">The connection metadata</param>
        internal void MetaPend(long tg, long dp, string cn, TMetadata tm)
        {
            var pn = metaPending[tg] ?? CTree<long, CTree<string, TMetadata>>.Empty;
            var td = pn[dp] ?? CTree<string, TMetadata>.Empty;
            metaPending += (tg, pn + (dp, td + (cn, tm)));
        }
        internal virtual TriggerActivation FindTriggerActivation(long tabledefpos)
        {
            return next?.FindTriggerActivation(tabledefpos)
                ?? throw new PEException("PE600");
        }
        internal Ident? FixI(Ident? id)
        {
            if (id == null)
                return null;
            return new Ident(id.ident, Fix(id.uid), FixI(id.sub));
        }
        internal CTree<int,long> FixTil(CTree<int,long> ord)
        {
            var r = CTree<int,long>.Empty;
            var ch = false;
            for (var b = ord.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var p = b.value();
                var f = Fix(p);
                if (k != b.key() || p != f)
                    ch = true;
                if (f>0)
                    r += (k,f);
            }
            return ch ? r : ord;
        }
        internal CList<long> FixLl(CList<long> ord)
        {
            var r = CList<long>.Empty;
            var ch = false;
            for (var b = ord.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    var f = Fix(p);
                    if (f <= 0)
                        continue;
                    if (p != f)
                        ch = true;
                    r += f;
                }
            return ch ? r : ord;
        }
        internal CList<(long,long)> FixLll(CList<(long,long)> ord)
        {
            var r = CList<(long,long)>.Empty;
            var ch = false;
            for (var b = ord.First(); b != null; b = b.Next())
            {
                var (p, q) = b.value();
                var f = Fix(p);
                if (f > 0 && f != p)
                { 
                    ch = true;
                    p = f;
                }
                var g = Fix(q);
                if (g > 0 && g != q)
                {
                    ch = true;
                    q = g;
                }
                r += (p,q);
            }
            return ch ? r : ord;
        }
        internal CList<CList<long>> FixLLl(CList<CList<long>> stms)
        {
            var r = CList<CList<long>>.Empty;
            var ch = false;
            for (var b = stms.First(); b != null; b = b.Next())
                if (b.value() is CList<long> rr)
                {
                    var f = FixLl(rr);
                    if (rr != f)
                        ch = true;
                    r += f;
                }
            return ch ? r : stms;
        }
        internal BList<Domain> FixBD(BList<Domain> ds)
        {
            var r = BList<Domain>.Empty;
            var ch = false;
            for (var b = ds.First(); b != null; b = b.Next())
                if (b.value() is Domain d)
                {
                    var nd = (Domain)d.Fix(this);
                    if (d != nd)
                        ch = true;
                    r += nd;
                }
            return ch ? r : ds;
        }
        internal BList<Grouping> FixBG(BList<Grouping> gs)
        {
            var r = BList<Grouping>.Empty;
            var ch = false;
            for (var b = gs.First(); b != null; b = b.Next())
                if (b.value() is Grouping og)
                {
                    var g = (Grouping)og.Fix(this);
                    ch = ch || g != b.value();
                    r += g;
                }
            return ch ? r : gs;
        }
        internal CTree<UpdateAssignment,bool> FixTub(CTree<UpdateAssignment,bool> us)
        {
            for (var b = us.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var u = (UpdateAssignment)k.Fix(this);
                if (u != k)
                us = us - k + (u,true);
            }
            return us;
        }
        internal CList<TypedValue> FixLV(CList<TypedValue> key)
        {
            var r = CList<TypedValue>.Empty;
            var ch = false;
            for (var b = key.First(); b != null; b = b.Next())
                if (b.value() is TypedValue p)
                {
                    var f = p.Fix(this);
                    if (p != f)
                        ch = true;
                    r += f;
                }
            return ch ? r : key;
        }
        internal CTree<long,V> Fix<V>(CTree<long,V> ms) where V:IComparable
        {
            for (var b=ms.First();b is not null;b=b.Next())
            {
                var k = b.key();
                var m = Fix(k);
                if (m != k)
                    ms = ms -k + (m, b.value());
            }
            return ms;
        }
        internal CTree<K,long> Fix<K>(CTree<K, long> ms) where K:IComparable
        {
            for (var b = ms.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    var m = Fix(p);
                    if (m != p)
                        ms += (b.key(), m);
                }
            return ms;
        }
        internal CTree<long,bool> FixTlb(CTree<long,bool> fi)
        {
            for (var b = fi.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var p = Fix(k);
                if (p != b.key())
                    fi = fi - k + (p,true);
            }
            return fi;
        }
        internal CTree<UpdateAssignment,bool> FixTUb(CTree<UpdateAssignment,bool> u)
        {
            for (var b = u.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var p = (UpdateAssignment)k.Fix(this);
                if (p != k)
                    u += (p, true);
            }
            return u;
        }
        internal CTree<GqlNode, Qlx>? FixTGq(object u)
        {
            if (u is null)
                return null;
            var r = CTree<GqlNode, Qlx>.Empty;
            for (var b = (u as CTree<GqlNode,Qlx>)?.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var p = (GqlNode)k.Fix(this);
                if (p != k)
                    r += (p, b.value());
            }
            return r;
        }
        internal BTree<long,ObInfo> Fix(BTree<long,ObInfo> oi)
        {
            for (var b=oi.First();b is not null;b=b.Next())
            {
                var k = b.key();
                var ns = (ObInfo)b.value().Fix(this);
               var nk = Fix(k);
                if (k != nk || ns!=b.value())
                    oi = oi - k + (nk, ns);
            }
            return oi;
        }
        internal CTree<long, TypedValue> FixTlV(CTree<long, TypedValue> vt)
        {
            for (var b = vt.First(); b != null; b = b.Next())
                if (b.value() is TypedValue ov)
                {
                    var k = b.key();
                    var p = Fix(k);
                    var v = ov.Fix(this);
                    if (p != b.key() || v != b.value())
                        vt = vt - k + (p, v);
                }
            return vt;
        }
        internal CTree<string,TypedValue> FixTsV(CTree<string, TypedValue> a)
        {
            for (var b = a.First(); b != null; b = b.Next())
                if (b.value() is TypedValue ov)
                {
                    var p = b.key();
                    var v = ov.Fix(this);
                    if (v != b.value())
                        a += (p, v);
                }
            return a;
        }
        internal CTree<Qlx, TypedValue> FixTQV(CTree<Qlx, TypedValue> a)
        {
            for (var b = a.First(); b != null; b = b.Next())
                if (b.value() is TypedValue ov)
                {
                    var p = b.key();
                    var v = ov.Fix(this);
                    if (v != b.value())
                        a += (p, v);
                }
            return a;
        }
        internal CTree<TypedValue,long> FixTVl(CTree<TypedValue,long> mu)
        {
            for (var b = mu.First(); b != null; b = b.Next())
            if (b.value() is long v){
                var p = b.key().Fix(this);
                var q = uids[v];
                if (p != b.key() || q != b.value())
                    mu = mu - b.key() + (p, q);
            }
            return mu;
        }
        internal CTree<TypedValue, bool> FixTVb(CTree<TypedValue, bool> mu)
        {
             for (var b = mu.First(); b != null; b = b.Next())
                {
                    var p = b.key().Fix(this);
                    if (p != b.key())
                        mu = mu - b.key() + (p, true);
                }
            return mu;
        }
        internal BTree<long,Names> FixTlN(BTree<long,Names> ds)
        {
            for (var b=ds.First(); b != null;b=b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nk = Fix(k);
                var nv = v.Fix(this);
                if (nv != v || nk != k)
                    ds = ds - k + (nk, nv);
            }
            return ds;
        }
        internal BList<(long,long)> FixLll(BList<(long,long)> cs)
        {
            var r = BList<(long,long)>.Empty;
            for (var b = cs.First();b is not null; b=b.Next())
            {
                var (w, x) = b.value();
                r += (Fix(w), Fix(x));
            }
            return r;
        }
        internal CTree<long,CTree<long,bool>> FixTlTlb(CTree<long, CTree<long,bool>> ma)
        {
            for (var b = ma.First(); b != null; b = b.Next())
                if (b.value() is CTree<long, bool> x)
                {
                    var k = b.key();
                    var p = Fix(k);
                    var v = FixTlb(x);
                    if ( p != k || v != b.value())
                        ma = ma - k + (p, v);
                }
            return ma;
        }
        internal CTree<Domain, bool> FixTDb(CTree<Domain, bool> su)
        {
            for (var b = su.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = (Domain)(db.objects[Fix(k.defpos)]??throw new PEException("PE80881"));
                if (nk.CompareTo(k)!=0)
                    su = su -k + (nk, true);
            }
            return su;
        }
        internal CTree<Domain,TConnector> FixTDV(CTree<Domain,TConnector> cs)
        {
            for (var b = cs.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var v = b.value();
                var nk = (Domain)(db.objects[Fix(k.defpos)] ?? throw new PEException("PE80881"));
                var nv = v.Fix(this);
                if (nk.CompareTo(k) != 0 || v.CompareTo(nv)!=0)
                    cs = cs - k + (nk, nv);
            }
            return cs;
        }
        internal CTree<Domain,CTree<long,bool>> FixTDTlb(CTree<Domain,CTree<long,bool>> xs)
        {
            for (var b = xs.First(); b != null; b = b.Next())
                if (b.value() is CTree<long, bool> x)
                {
                    var k = b.key();
                    if (k.defpos != -1L)
                        k = (Domain)(db.objects[Fix(k.defpos)] ?? throw new PEException("PE80882"));
                    var nk = (Domain)k.Fix(this);
                    var v = FixTlb(x);
                    if (nk.CompareTo(k)!=0 || v != b.value())
                        xs = xs - k + (nk, v);
                }
            return xs;
        }
        internal CTree<CTree<int, long>, Domain> FixTTilD(CTree<CTree<int, long>, Domain> xs)
        {
            for (var b = xs.First(); b != null; b = b.Next())
                if (b.key() is CTree<int, long> k)
                {
                    var nk = FixTil(k);
                    var nv = (Domain)b.value().Fix(this);
                    if (nk.CompareTo(k) != 0 || nv!=b.value())
                        xs = xs - k + (nk, nv);
                }
            return xs;
        }
        internal CTree<CTree<int,long>, CTree<long, bool>> FixTTilTlb(CTree<CTree<int,long>, CTree<long, bool>> xs)
        {
            for (var b = xs.First(); b != null; b = b.Next())
                if (b.key() is CTree<int,long> k && b.value() is CTree<long, bool> x)
                {
                    var nk = FixTil(k);
                    var nv = FixTlb(x);
                    if (nk.CompareTo(k)!=0|| nv != x)
                        xs = xs - k + (nk, nv);
                }
            return xs;
        }
        internal CTree<long,Domain> FixTlD(CTree<long,Domain> rs)
        {
            for (var b = rs.First(); b != null; b = b.Next())
                if (db.objects[Fix(b.value().defpos)] is Domain od)
                {
                    var k = b.key();
                    var p = Fix(k);
                    if (p < -1L)
                        continue;
                    if (k != p)
                        rs -= k;
                    var d = (Domain)od.Fix(this);
                    if (p != k || d != od)
                        rs += (p, d);
                }
            return rs;
        }
        internal CTree<long, CTree<Domain, bool>> FixTlTDb(CTree<long, CTree<Domain,bool>> rs)
        {
            for (var b = rs.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = Fix(k);
                if (k != nk)
                    rs -= k;
                var v = b.value();
                var nv = FixTDb(v);
                if (k!=nk || v!=nv)
                    rs += (nk, nv);
            }
            return rs;
        }
        internal CTree<long, CTree<long, CTree<long, bool>>> FixTlTlTlb(CTree<long, CTree<long, CTree<long, bool>>> es)
        {
            for (var b = es.First(); b != null; b = b.Next())
                if (b.value() is CTree<long, CTree<long, bool>> bt)
                {
                    var k = b.key();
                    var nk = Fix(k);
                    var bv = FixTlTlb(bt);
                    if (nk != k)
                        es -= k;
                    if (nk != k || bv != bt)
                        es += (nk, FixTlTlb(bv));
                }
            return es;
        }
        internal CTree<long, long> FixTll(CTree<long, long> rs)
        {
            for (var b = rs.First(); b != null; b = b.Next())
                if (b.value() is long v)
                {
                    var k = b.key();
                    var p = Fix(k);
                    var d = Fix(v);
                    if (p != k)
                        rs -= k;
                    if (p != k || d != v)
                        rs += (p, d);
                }
            return rs;
        }
        internal BList<(long, long)> FixBll(BList<(long, long)> rs)
        {
            var r = BList<(long, long)>.Empty;
            var ch = false;
            for (var b = rs.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var (v1, v2) = b.value();
                var n1 = Fix(v1);
                var n2 = Fix(v2);
                if (n1 != v1 || n2 != v2)
                    ch = true;
                r += (n1, n2);
            }
            return ch ? r : rs;
        }
        internal BList<(long, TRow)> FixBlT(BList<(long, TRow)> rs)
        {
            var r = BList<(long, TRow)>.Empty;
            var ch = false;
            for (var b = rs.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var (v1, v2) = b.value();
                var n1 = Fix(v1);
                var n2 = new TRow((Domain)v2.dataType.Fix(this),FixTlV(v2.values));
                if (n1 != v1 || n2 != v2)
                    ch = true;
                r += (n1, n2);
            }
            return ch ? r : rs;
        }
        internal BTree<long, (long, long)> FixBlll(BTree<long, (long, long)> ds)
        {
            for (var b = ds.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = Fix(k);
                var (v, p) = b.value();
                var nv = Fix(v);
                var np = Fix(p);
                if (nk != k)
                    ds -= k;
                if (nk != k || nv != v || np != p)
                    ds += (nk, (nv, np));
            }
            return ds;
        }
        internal CTree<long, CTree<long, bool>> FixTTllb(CTree<long, CTree<long, bool>> ds)
        {
            for (var b = ds.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = Fix(k);
                var v = b.value();
                var nv = Fix(v);
                if (nk != k)
                    ds -= k;
                if (nk != k || nv != v)
                    ds += (nk, nv);
            }
            return ds;
        }
        internal CTree<string, CTree<Qlx, long>> FixTsTql(CTree<string, CTree<Qlx, long>> mo)
        {
            for (var b = mo.First(); b != null; b = b.Next())
            {
                var t = b.value();
                for (var c = t.First(); c != null; c = c.Next())
                    t += (c.key(),Fix(c.value()));
                mo += (b.key(), t);
            }
            return mo;
        }
        internal CTree<PTrigger.TrigType, CTree<long, bool>> FixTTElb(CTree<PTrigger.TrigType, CTree<long, bool>> t)
        {
            var r = CTree<PTrigger.TrigType, CTree<long, bool>>.Empty;
            for (var b = t.First(); b != null; b = b.Next())
                if (b.value() is CTree<long, bool> x)
                {
                    var p = b.key();
                    r += (p, FixTlb(x));
                }
            return r;
        }
        internal BTree<long,TableRow> FixTlR(BTree<long,TableRow> t) 
        {
            for (var b=t.First();b!=null;b=b.Next())
            {
                var k = b.key();
                var nk = Fix(k);
                if (k != nk)
                    t -= k;
                var r = b.value()??throw new PEException("70771");
                var nr = r.Fix(this);
                if (nk>0 && !r.Equals(nr))
                    t += (nk, nr);
            }
            return t;
        }
        internal CTree<long, CList<TypedValue>> FixTlLV(CTree<long, CList<TypedValue>> t)
        {
            for (var b = t.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var nk = Fix(k);
                if (k != nk)
                    t -= k;
                var r = b.value();
                var nr = FixLV(r);
                if (nk > 0 && !r.Equals(nr))
                    t += (nk, nr);
            }
            return t;
        }
        internal CTree<long, string> FixTls(CTree<long, string> t)
        {
            for (var b=t.First();b!=null;b=b.Next())
            {
                var k = b.key();
                var nk = Fix(k);
                if (nk != k)
                    t = t-k+(nk,b.value());
            }
            return t;
        }

        internal CTree<Domain,CTree<long,bool>> Nodes()
        {
            var g = CurrentGraph();
            var ns = g.nodes;
            for (var b = cursors.First(); b != null; b = b.Next())
                for (var c = b.value().First(); c != null; c = c.Next())
                    if (c.Value() is TNode n)
                    {
                        var ts = ns[n.dataType] ?? CTree<long, bool>.Empty;
                        ns += (n.dataType, ts + (n.defpos, true));
                    }
                    else if (c.Value() is TRef r
                        && db.objects[r.dataType.elType?.defpos??-1L] is Table t
                        && r.ToLong() is long p
                        && t.tableRows[p] is TableRow tr)
                    {
                        var ts = ns[t] ?? CTree<long, bool>.Empty;
                        ns += (t,ts+(p,true));
                    }
            return ns;
        }

        internal CTree<string,TypedValue> Scenarii()
        {
            return CurrentGraph().scenarii;
        }
    }

    internal class Connection
    {
        // uid range for prepared statements is HeapStart=0x7000000000000000-0x7fffffffffffffff
        long _nextPrep = Transaction.HeapStart;
        internal long nextPrep => _nextPrep;
        internal readonly TCPStream? _tcp = null;
        internal readonly bool caseSensitive = false;
        internal bool refIdsToPos = false, json = false;
        internal DateTime awake = DateTime.Now;
        internal readonly byte[] awakeBuf = [0, 1, (byte)Responses.Continue]; 
        /// <summary>
        /// A tree of prepared statements, whose object persist
        /// in the base context for the connection.
        /// </summary>
        BTree<string, PreparedStatement> _prepared = BTree<string, PreparedStatement>.Empty;
        /// <summary>
        ///  A tree of prepared edge-interventions, to replace edge e with source type cn
        ///  and destination type d with edge type n
        /// </summary>
        internal CTree<string, CTree<string, CTree<string, string>>> edgeTypes =
             CTree<string, CTree<string, CTree<string, string>>>.Empty;
        internal BTree<string, PreparedStatement> prepared => _prepared;
        /// <summary>
        /// Connection string details
        /// </summary>
        internal BTree<string, string> props = BTree<string, string>.Empty;
        public Connection(BTree<string,string>? cs=null)
        {
            if (cs != null)
                props = cs;
            if (props["CaseSensitive"] == "true")
                caseSensitive = true;
        }
        internal Connection(TCPStream tcp,BTree<string,string> cs)
        {
            _tcp = tcp;
            props = cs;
            if (props["CaseSensitive"] == "true")
                caseSensitive = true;
        }
        internal void Awake()
        {
            if (DateTime.Now - awake >TimeSpan.FromSeconds(20))
            {
                _tcp?.SendAwake();
                awake = DateTime.Now;
            }
        }
        public void Add(string nm,PreparedStatement ps)
        {
            _prepared += (nm, ps);
            if (ps.framing.obs.Last() is ABookmark<long,DBObject> b)
                _nextPrep = b.key();
        }
        public void Add(string nm, string n)
        {
            var i = nm.IndexOf('(');
            var e = nm[..i]; // a (conflicting) edge type nmame
            var j = nm.IndexOf(',');
            var s = nm.Substring(i + 1, j - i - 1); // its source node type
            var d = nm.Substring(j + 1, s.Length - j - 2); // its dest node type
            var t = edgeTypes[e] ?? CTree<string, CTree<string, string>>.Empty;
            var u = t[s] ?? CTree<string, string>.Empty;
            u += (d, n);  // rename it to n
            t +=  (s, u);
            edgeTypes += (e, t);
        }
    }
    /// <summary>
    /// The Framing of an DBObject contains executable-range objects only,
    /// which were created by the Compiled classes on load or during parsing.
    /// </summary>
    internal class Framing : Basis // for compiled code
    {
        internal const long
            Obs = -449;     // ObTree 
        public ObTree obs => 
            (ObTree?)mem[Obs]??ObTree.Empty;
        public Domain valueType => (Domain)(mem[Executable.ValueType] ?? Domain.Null);
        public Rvv? withRvv => (Rvv?)mem[Rvv.RVV];
        internal static Framing Empty = new();
        Framing() { }
        Framing(BTree<long,object> m) :base(m) 
        { }
        internal Framing(Context cx,long nst) : base(_Mem(cx,nst))
        { }
        static BTree<long, object> _Mem(Context cx,long nst)
        { 
            var r = BTree<long, object>.Empty;
            if (cx.result is RowSet rs)
                r += (Executable.ValueType, rs);
            else if (cx.val is TypedValue rv && rv!=TNull.Value)
                r += (Executable.ValueType, rv.dataType);
            if (cx.affected is not null)
                 r+= (Rvv.RVV, cx.affected);
            var os = ObTree.Empty;
            for (var b = cx.obs.PositionAt(nst); b != null; b = b.Next())
            {
                var k = b.key();
                if (cx.parse!=ExecuteStatus.Prepare &&
                    k >= Transaction.HeapStart) // we only want new executables
                    continue;
                if (b.value() is DBObject v)
                    os += (k, v);
            }
            return r + (Obs, os) + (ObInfo._Names,cx.names);
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new Framing(m);
        }
        public static Framing operator+(Framing f,(long,object)x)
        {
            var (dp, ob) = x;
            if (f.mem[dp] == ob)
                return f;
            return new Framing(f.mem + x);
        }
        public static Framing operator+(Framing f,Framing nf)
        {
            return f + (Obs, f.obs + nf.obs);
        }
        internal override Basis Fix(Context cx)
        {
            var r = (Framing)base.Fix(cx);
            var os = obs;
            for (var b = obs.First(); b != null; b = b.Next())
                if (b.value() is DBObject ob)
                {
                    var k = b.key();
                    var nk = cx.Fix(k);
                    var nb = (DBObject)ob.Fix(cx);
                    if (k != nk)
                    {
                        nb = nb.Relocate(nk);
                        if (k < Transaction.Executables || k >= Transaction.HeapStart) // don't remove virtual keymap
                            os -= k;  // or RestView
                                      //         cx.Remove(ob); typically ob will not be in cx
                    }
                    if (nb != ob)
                    {
                        os += (ob.defpos, nb);
                        cx.Add(nb);
                    }
                }
            r += (Obs, os);
            r += (Executable.ValueType, (Domain)valueType.Fix(cx));
            return r;
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, mem);
            var os = obs;
            for (var b = obs.First(); b != null; b = b.Next())
                if (b.value() is DBObject ob)
                {
                    var k = b.key();
                    var nk = cx.Fix(k);
                    var nb = (DBObject)ob.Fix(cx);
                    if (k != nk)
                    {
                        nb = nb.Relocate(nk);
                        if (k < Transaction.Executables || k >= Transaction.HeapStart) // don't remove virtual keymap
                            os -= k;  // or RestView
                                      //         cx.Remove(ob); typically ob will not be in cx
                    }
                    if (nb != ob)
                    {
                        os += (ob.defpos, nb);
                        cx.Add(nb);
                    }
                }
            r += (Obs, os);
            r += (Executable.ValueType, valueType.Fix(cx));
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            var cm = " (";
            for (var b = obs.First(); b != null; b = b.Next())
            {
                sb.Append(cm); cm = ","; sb.Append(DBObject.Uid(b.key())); 
                sb.Append(' '); sb.Append(b.value());
            }
            sb.Append(')');
            if (valueType.kind!=Qlx.Null)
            {
                sb.Append(" DataType ");sb.Append(valueType);
            }
            return sb.ToString();
        }
    }
    internal class Register
    {
        /// <summary>
        /// The current partition
        /// </summary>
        internal RTree? wtree = null;
        /// <summary>
        /// The bookmark for the current row
        /// </summary>
        internal Cursor? wrb = null;
        /// the valueType of COUNT
        /// </summary>
        internal long count = 0L;
        /// <summary>
        /// The row number
        /// </summary>
        internal long row = -1L;
        /// <summary>
        /// the results of MAX, MIN, FIRST, LAST, ARRAY, RESTRICT
        /// </summary>
        internal TypedValue? acc;
        /// <summary>
        /// the results of XMLAGG
        /// </summary>
        internal StringBuilder? sb = null;
        /// <summary>
        ///  the sort of sum/max/min we have
        /// </summary>
        internal Domain sumType = Domain.Null;
        /// <summary>
        ///  the sum of long
        /// </summary>
        internal long sumLong = 0L;
        /// <summary>
        /// the sum of INTEGER
        /// </summary>
        internal Integer? sumInteger = null;
        /// <summary>
        /// the sum of double
        /// </summary>
        internal double sum1, acc1;
        /// <summary>
        /// the sum of Decimal
        /// </summary>
        internal Numeric? sumDecimal = null;
        /// <summary>
        /// the boolean valueType so far
        /// </summary>
        internal bool? bval = null;
        /// <summary>
        /// a multiset for accumulating things
        /// </summary>
        internal TMultiset? mset = null;
        internal Register(Context cx,TRow key,SqlFunction sf)
        {
            var oc = cx.values;
            var dp = sf.window;
            if (dp >=0L && cx.obs[dp] is WindowSpecification ws)
            {
                var t1 = cx.funcs[sf.from] ?? BTree<TRow, BTree<long, Register>>.Empty;
                var t2 = t1[key] ?? BTree<long, Register>.Empty;
                t2 += (sf.defpos, this);
                t1 += (key, t2);
                cx.funcs += (sf.from, t1);  // prevent stack oflow
                var dm = (ws.order!=Domain.Row)?ws.order:ws.partition;
                if (dm != null)
                {
                    wtree = new RTree(dp, cx, dm, TreeBehaviour.Allow, TreeBehaviour.Allow);
                    if (cx.obs[sf.from] is RowSet fm && cx.obs[fm.source] is RowSet sce)
                    {
                        for (var e = sce.First(cx); e != null; e = e.Next(cx))
                        {
                            var vs = CTree<long, TypedValue>.Empty;
                            cx.cursors += (dp, e);
                            for (var b = dm.rowType.First(); b != null; b = b.Next())
                                if (b.value() is long p && cx.obs[p] is QlValue s)
                                    vs += (s.defpos, s.Eval(cx));
                            var rw = new TRow(dm, vs);
                            RTree.Add(ref wtree, rw, cx.cursors);
                        }
                    } else // use cx.binding
                    {
                        var vs = CTree<long, TypedValue>.Empty;
                        for (var b = dm.rowType.First(); b != null; b = b.Next())
                            if (b.value() is long p && cx.obs[p] is QlValue s)
                                vs += (s.defpos, s.Eval(cx));
                        var rw = new TRow(dm, vs);
                        RTree.Add(ref wtree, rw, cx.cursors);
                    }
                }
            }
            cx.values = oc;
        }
        public override string ToString()
        {
            var s = new StringBuilder("{");
            if (count != 0L) { s.Append(count); s.Append(' '); }
            if (sb != null) { s.Append(sb); s.Append(' '); }
            if (row>=0) { s.Append(row); s.Append(' '); }
            switch (sumType.kind)
            {
                case Qlx.COLLECT:
                case Qlx.EVERY:
                case Qlx.FUSION:
                case Qlx.INTERSECTION:
                    if (mset is not null) s.Append(mset);
                    break;
                case Qlx.INT:
                case Qlx.INTEGER:
                    if (sumInteger is Integer i)
                        s.Append(i.ToString());
                    else
                        s.Append(sumLong);
                    break;
                case Qlx.REAL:
                    s.Append(sum1); break;
                case Qlx.NUMERIC:
                    if (sumDecimal is not null)
                        s.Append(sumDecimal); 
                    break;
                case Qlx.BOOLEAN:
                    s.Append(bval); break;
                case Qlx.MAX:
                case Qlx.MIN:
                case Qlx.RESTRICT:
                    s.Append(acc); break;
                case Qlx.STDDEV_POP:
                case Qlx.STDDEV_SAMP:
                    s.Append(sum1); s.Append(' ');
                    s.Append(acc1); 
                    break;
            }
            s.Append('}');
            return s.ToString();
        }

        internal void AddIn(Context cx,SqlFunction fn, QlValue? vl, TypedValue v)
        {
            if (fn.mod == Qlx.DISTINCT && vl is not null)
            {
                if (mset == null)
                    mset = new TMultiset(Domain.FindOrCreateDomain(cx,new Domain(-1L,Domain.SetType.mem+(Domain.Element,vl.domain))));
                else if (mset.Contains(v))
                    return;
                mset = mset.Add(v);
            }
            switch (fn.op)
            {
                case Qlx.AVG:
                    if (v == null)
                        break;
                    count += v.Cardinality();
                    goto case Qlx.SUM;
                case Qlx.ANY:
                    {
                        if (fn.window >= 0)
                            goto case Qlx.COLLECT;
                        if (v is TBool tb)
                            bval = (bval is bool xf) ?
                                (tb.value is bool xt) ? (xf || xt) : xf
                                : null;
                        break;
                    }
                case Qlx.COLLECT:
                    {
                        if (vl is null || v is TNull)
                            break;
                        mset ??= new TMultiset(v.dataType);
                        mset = mset.Add(v);
                        break;
                    }
                case Qlx.COUNT:
                    if (fn.mod == Qlx.TIMES && v == TNull.Value)
                        count++;
                    else
                        count += v.Cardinality();
                    break;
                case Qlx.EVERY:
                    {
                        if (v is TBool vb)
                            bval = ((bval is bool xf) && (vb.value is bool xv)) ? (xf && xv) : null;
                        break;
                    }
                case Qlx.FIRST:
                    {
                        if (cx.obs[fn.val] != null && acc == null)
                            acc = v.First()?.Value() ?? TNull.Value;
                        break;
                    }
                case Qlx.FUSION:
                    {
                        if (vl?.domain is not Domain dm)
                            throw new PEException("PE48194");
                        if (mset == null)
                        {
                            if (dm.elType is Domain de)
                                mset = new TMultiset(de);
                        }
                        else
                            mset = TMultiset.Union(mset, v as TMultiset, true);
                        break;
                    }
                case Qlx.INTERSECTION:
                    {
                        var mv = v as TMultiset;
                        if (mset == null)
                            mset = mv;
                        else
                            mset = TMultiset.Intersect(mset, mv, true);
                        break;
                    }
                case Qlx.LAST:
                    {
                        acc = v.Last()?.Value() ?? TNull.Value;
                        break;
                    }
                case Qlx.MAX:
                    {
                        if (v != TNull.Value && (acc == null || acc.CompareTo(v) < 0))
                            acc = v.Max();
                        break;
                    }
                case Qlx.MIN:
                    {
                        if (v != TNull.Value && (acc == null || acc.CompareTo(v) > 0))
                            acc = v.Min();
                        break;
                    }
                case Qlx.RESTRICT:
                    {
                        if (v != TNull.Value && (acc == null || acc.CompareTo(v) == 0))
                            acc = v;
                        else
                        if (cx.conn._tcp is not null) throw new DBException("42170", vl?.name ?? "");
                        break;
                    }
                case Qlx.STDDEV_POP:
                    {
                        var dv = v.ToDouble();
                        sum1 += dv;
                        acc1 += dv * dv;
                        count++;
                        break;
                    }
                case Qlx.STDDEV_SAMP: goto case Qlx.STDDEV_POP;
                case Qlx.SOME: goto case Qlx.ANY;
                case Qlx.SUM:
                    {
                        switch (sumType.kind)
                        {
                            case Qlx.ARRAY:
                                {
                                    if (sumType.kind == Qlx.CONTENT && sumType.elType is not null)
                                        sumType = sumType.elType;
                                    for (var i = 0; i < v.Cardinality(); i++)
                                        if (v[i] is TInteger iv)
                                        {
                                            sumType = Domain.Int;
                                            sumInteger = (sumInteger is Integer os) ?
                                                os + iv.ivalue : iv.ivalue;
                                        }
                                        else if (v[i] is TInt vc)
                                        {
                                            sumType = Domain.Int;
                                            sumLong += vc.value;
                                        }
                                        else if (v[i] is TReal rv)
                                        {
                                            sumType = Domain.Real;
                                            sum1 += rv.dvalue;
                                        }
                                        else if (v[i] is TNumeric nv)
                                        {
                                            sumType = Domain._Numeric;
                                            sumDecimal = (sumDecimal is Numeric od) ?
                                                od + nv.value : nv.value;
                                            break;
                                        }
                                    break;
                                }
                            case Qlx.CONTENT:
                                {
                                    if (v is TInteger iv)
                                    {
                                        sumType = Domain.Int;
                                        sumInteger = iv.ivalue;
                                    }
                                    else if (v is TInt vc)
                                    {
                                        sumType = Domain.Int;
                                        sumLong = vc.value;
                                    }
                                    else if (v is TReal rv)
                                    {
                                        sumType = Domain.Real;
                                        sum1 = rv.dvalue;
                                    }
                                    else if (v is TNumeric nv)
                                    {
                                        sumType = Domain._Numeric;
                                        sumDecimal = nv.value;
                                    }
                                    else if (v is not TNull)
                                        throw new DBException("22000", fn.domain.kind);
                                }
                                break;
                            case Qlx.INTEGER:
                                if (v is TInteger vn)
                                {
                                    Integer a = vn.ivalue;
                                    if (sumInteger is null)
                                        sumInteger = new Integer(sumLong) + a;
                                    else
                                        sumInteger += a;
                                }
                                else if (v is TInt vi)
                                {
                                    var a = vi.value;
                                    if (sumInteger is null)
                                    {
                                        if ((a > 0) ? (sumLong <= long.MaxValue - a) : (sumLong >= long.MinValue - a))
                                            sumLong += a;
                                        else
                                            sumInteger = new Integer(sumLong) + new Integer(a);
                                    }
                                    else
                                        sumInteger += new Integer(a);
                                }
                                break;
                            case Qlx.REAL:
                                {
                                    if (v is TReal rv)
                                        sum1 += rv.dvalue;
                                }
                                break;
                            case Qlx.NUMERIC:
                                {
                                    if (v is TNumeric nv)
                                    {
                                        if (sumDecimal is not Numeric sn)
                                            sn = Numeric.Zero;
                                        sumDecimal = sn + nv.value;
                                    }
                                }
                                break;
                        }
                        break;
                    }
            }
        }
    }
    /// <summary>
    /// A period specification occurs in a table reference: AS OF/BETWEEN/FROM
    /// </summary>
    internal class PeriodSpec
    {
        /// <summary>
        /// the name of the period
        /// </summary>
        public readonly string periodname;
        /// <summary>
        /// AS, BETWEEN, SYMMETRIC, FROM
        /// </summary>
        public readonly Qlx kind = Qlx.NO;  
        /// <summary>
        /// The first point in time specified
        /// </summary>
        public readonly QlValue? time1 = null;
        /// <summary>
        /// The _inner point in time specified
        /// </summary>
        public readonly QlValue? time2 = null;
        internal PeriodSpec(string n,Qlx k,QlValue? t1,QlValue? t2)
        {
            periodname = n; kind = k; time1 = t1; time2 = t2;
        }

        internal PeriodSpec Fix(Context context)
        {
            return new PeriodSpec(periodname, kind, (QlValue?)time1?.Fix(context), (QlValue?)time2?.Fix(context));
        }
    }
    /// <summary>
    /// No transaction history here
    /// </summary>
    internal class ETag :Basis 
    {
        internal const long
            AssertMatch = -453,  // string Rvv for If-Match
            HighWaterMark = -463, // DB length for If-Match W/
            AssertUnmodifiedSince = -451; // HttpDate
        internal long highWaterMark => (long)(mem[HighWaterMark] ?? -1L); // Database length
        internal THttpDate? assertUnmodifiedSince => (THttpDate?)mem[AssertUnmodifiedSince];
        internal Rvv assertMatch => (Rvv?)mem[AssertMatch]??Rvv.Empty;
        internal static ETag Empty = new(BTree<long, object>.Empty); 
        public ETag(Database d,Rvv rv) :base(_Mem(d,rv))
        { }
        static BTree<long,object> _Mem(Database d,Rvv rv)
        {
            var r = BTree<long, object>.Empty +  (AssertMatch, rv) + (HighWaterMark, d.length);
            if (d.lastModified is DateTime dt)
                r += (AssertUnmodifiedSince, new THttpDate(dt));
            return r;
        }
        protected ETag(BTree<long, object> m) : base(m) { }
        public static ETag operator+ (ETag e,(long,object) x)
        {
            var (dp, ob) = x;
            if (e.mem[dp] == ob)
                return e;
            return new ETag(e.mem + x);
        }
        public static ETag operator-(ETag e,long p)
        {
            return new ETag(e.mem - p);
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new ETag(m);
        }
        public override string ToString()
        {
            var sb = new StringBuilder();
            sb.Append(assertMatch); sb.Append('@');
            sb.Append(highWaterMark); sb.Append('=');
            sb.Append(assertUnmodifiedSince);
            return sb.ToString();
        }
    }
}
