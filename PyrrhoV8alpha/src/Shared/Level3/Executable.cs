using Microsoft.Win32.SafeHandles;
using Pyrrho.Common;
using Pyrrho.Level2;
using Pyrrho.Level4;
using Pyrrho.Level5;
using System.Net.Cache;
using System.Text;
// Pyrrho Database Engine by Malcolm Crowe at the University of the West of Scotland
// (c) Malcolm Crowe, University of the West of Scotland 2004-2026
//
// This software is without support and no liability for damage consequential to use.
// You can view and test this code
// You may incorporate any part of this code in other software if its origin 
// and authorship is suitably acknowledged.

namespace Pyrrho.Level3
{
    /// <summary>
    /// IMMUTABLE SHAREABLE
    /// In Gql, executable statements all specify valueType.
    /// On completion of Executable._Obey, we should have
    /// (cx.val==TNull.Value or cx.val.dataTypeEqualOrStrongSubtypeOf(valueType)) 
    /// and (cx.valueType<0L or cx.result.EqualOrStrongSubtypeOf(valueType)).
    /// In Sql, Executable statements can be used in stored procedures. 
    /// This class provides machinery to support control statements in stored procedures.
    /// Control statements (blocks) generally ovveride this basic infrastructure.
    /// The behaviour of condition handlers and loops requires some infrastructure here.
    /// By default a compound statement executes its tree of statements in sequence. But this ordering can be disturbed,
    /// and the transaction.breakto if not null will pop blocks off the stack until we catch the break.
    /// For example RETURN will set breakto to the previous stack (dynLink), as will the execution of an EXIT handler.
    /// CONTINUE will set breakto to the end of the enlcosing looping construct.
    /// BREAK will set breakto to just outside the current looping construct.
    /// BREAK nnn will set breakto just outside the named looping construct.
    /// An UNDO handler will restore the state to the defining point of the handler, and then EXIT.
    /// </summary>
	internal class Executable : DBObject
	{
        internal const long
            Label = -92, // string
            UseGraph = -481, // TGraph?
            ValueType = -93; // Domain of val (a TypedValue)
        /// <summary>
        /// The label for the Executable
        /// </summary>
        internal string? label => (string?)mem[Label];
        internal Domain valueType => (Domain)(mem[ValueType] ?? Domain.Null);
        internal TGraph? graph => mem[UseGraph]as TGraph;
        internal string create => (string)(mem[Source] ?? "");
        public static Executable Empty = new EmptyStatement(0);
        public Executable(Context cx, string cr)
            : this(cx.GetUid(), new BTree<long, object>(Source, cr)
                  +(Definer,cx.role.defpos)
                  +(Infos,new BTree<long,ObInfo>(cx.role.defpos,new ObInfo("",Grant.AllPrivileges)))) 
        { }
        internal Executable(long dp, BTree<long, object>? m=null)
            : base(dp, m??BTree<long,object>.Empty) { }
        /// <summary>
        /// Support execution of a tree of Executables, in an Activation.
        /// With break behaviour
        /// </summary>
        /// <param name="e">The Executables</param>
        /// <param name="tr">The transaction</param>
		internal static Context ObeyList(CList<long> stms, string label, Context cx)
        {
            Context act = new LabelledActivation(cx, label) { result = cx.result };
            for (var eb = stms.First(); eb is not null; eb = eb.Next())
                if (cx.obs[eb.value()] is Executable e) 
                    act = e._Obey(act);
            (act as LabelledActivation)?.signal?.Throw(cx);
            cx.db = act.db; // adopt changes into the transaction
            return act.SlideDown();
        }
       internal Context Obey(Context cx)
        {
            var oc = cx;
            if (graph != null)
            {
                cx = new Context(cx) { graph = graph};
            }
            if (cx is Activation ax)
                cx = _Obey(ax);
            else
            {
                var a = new LabelledActivation(cx,"");
                var r = _Obey(a);
                cx = a.SlideDown(); //??
                cx = r;
            }
            if (graph != null)
                cx = cx.SlideDown();
            return cx;
        }
        /// <summary>
        /// _Obey the Executable for the given Activation.
        /// Executables that are parsed already should have an override of _Obey
        /// and should not call this base implementation.
        /// Otherwise, provided we have execute privileges on this,
        /// we parse the source string and execute it with the definer's privileges
        /// </summary>
        /// <param name="cx">The context</param>
		public virtual Context _Obey(Context cx)
        {
            if (cx is not Activation)  // we have probably been called by base._Obey()
                throw new DBException("25000");
            var dr = cx.db.objects[definer] as Role ?? throw new DBException("42105");
            if (infos[cx.role.defpos] is not ObInfo oi || !oi.priv.HasFlag(Grant.Privilege.Execute)
                || cx.db.user==null)
                throw new DBException("42105");
            var pc = new Context(cx, dr, cx.db.user);
            var db = new Parser(cx).ParseSql(create, Domain.Content);
            pc.db = new Transaction(pc.db,DateTime.Now.Ticks,true);
            pc.done = ObTree.Empty;
            var r = pc.rdC;
            var ne = (db is Transaction) ? cx.checkEdges : BTree<long, TableRow>.Empty;
            pc = new(db, pc.conn) { rdC = r, checkEdges = ne };
            cx = pc.SlideDown();
            cx.db = pc.db;
            return cx;
        }
        internal static bool Calls(CList<long> ss,long defpos,Context cx)
        {
            for (var b = ss?.First(); b != null; b = b.Next())
                if (b.value() is long p && cx.obs[p]?.Calls(defpos, cx) == true)
                    return true;
            return false;
        }
        internal static bool Calls(CList<CList<long>> ss, long defpos, Context cx)
        {
            for (var b = ss?.First(); b != null; b = b.Next())
                if (b.value() is CList<long> p && Calls(p, defpos, cx) == true)
                    return true;
            return false;
        }
        public override string ToString()
        {
            var nm = GetType().Name;
            var sb = new StringBuilder(nm);
            if (mem.Contains(Label)) { sb.Append(' '); sb.Append(label); }
            if (valueType.kind!=Qlx.Null)
            { sb.Append(" Result: "); sb.Append(valueType); }
            if (mem.Contains(ObInfo.Name)) { sb.Append(' '); sb.Append(mem[ObInfo.Name]); }
            sb.Append(' ');sb.Append(Uid(defpos));
            return sb.ToString();
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return this;
        }
        internal override Basis New(BTree<long, object> m)
        {
            return this;
        }
        internal Executable Check(GQL w030)
        {
            if (w030 != GQL.None && w030 != gql)
                throw new DBException("42161", w030);
            return this;
        }

        internal object Replaced(Context context)
        {
            throw new NotImplementedException();
        }
    }
    internal class EmptyStatement(long dp) : Executable(dp)
    {
        public override Context _Obey(Context cx)
        {
            return cx;
        }
    }
    internal class RollbackStatement(long dp) : Executable(dp)
    {
        public override Context _Obey(Context cx)
        {
            cx.db.Rollback();
            throw new DBException("40000").ISO();
        }
    }
    internal class QueryStatement : Executable
    {
        internal const long
            Result = -196; // long Domain
        public long result => (long)(mem[Result] ?? -1L);
        public QueryStatement(long dp, Domain r)
            : base(dp, new BTree<long, object>(Result, r.defpos)+(_Domain,r)) 
        { }
        internal QueryStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static QueryStatement operator +(QueryStatement et, (long, object) x)
        {
            return new QueryStatement(et.defpos, et.mem + x);
        }
        public static QueryStatement operator +(QueryStatement rs, (Context, long, object) x)
        {
            var d = rs.depth;
            var m = rs.mem;
            var (cx, p, o) = x;
            if (rs.mem[p] == o)
                return rs;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > rs.depth)
                    m += (_Depth, d);
            }
            if (p == Result)
                m += (_Domain, cx._Dom(p));
            return (QueryStatement)rs.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new QueryStatement(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new QueryStatement(dp, m);
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return cx.obs[result]?.Calls(defpos, cx)??false;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (QueryStatement)base._Replace(cx, so, sv);
            var nu = ((RowSet?)cx.obs[result])?.Replace(cx, so, sv)?.defpos;
            if (nu!=result && nu is not null)
                r += (cx,Result, nu);
            return r;
        }
        public override Context _Obey(Context cx)
        {
            if (cx.obs[result] is RowSet rs)
            {
                cx.result = rs.Build(cx);
                return cx;
            }
            return base._Obey(cx);
        } 
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (result > 0L)
            {
                sb.Append(" Result="); sb.Append(Uid(result));
            }
            return sb.ToString();
        }
    }
    internal class NestedStatement : Executable
    {
        internal const long
             Stms = -96, // CList<long> Executable
             WfOK = -211; // window function allowed (note GQL v1 does not have window functions)
        /// <summary>
        /// The contained tree of Executables
        /// </summary>
        public CList<long> stms =>
               (CList<long>?)mem[Stms] ?? CList<long>.Empty;
        public bool wfOK => (bool)(mem[WfOK] ?? false);
        /// <summary>
        /// Constructor: create a compound statement
        /// </summary>
        /// <param name="n">The label for the compound statement</param>
        internal NestedStatement(long dp, Context cx, CList<long> ss,
               BTree<long, object> m)
               : base(dp, m + (Stms, ss) + (_Domain, cx.result ?? Domain.Null)
                     + (_Depth, cx.result?.depth ?? 1))
        {
            MatchStatement? ms = null; // limit 1 is quite likely and worth indicating toa preceding ms
            for (var b = ss.First(); b != null; b = b.Next())
                if (cx.obs[b.value()] is Executable e)
                    if (e is OrderAndPageStatement os && os.rowOrder == Domain.Null
                        && ms != null && os.offset==0)
                        cx.obs += (ms.defpos,ms + (RowSetSection.Size,os.size));
                    else
                        ms = e as MatchStatement; 
        }
        public NestedStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static NestedStatement operator +(NestedStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (NestedStatement)et.New(m + x);
        }

        public static NestedStatement operator +(NestedStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == Stms)
                m += (_Depth, cx._DepthLl((CList<long>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (NestedStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new NestedStatement(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new NestedStatement(dp, m);
        }
        internal Executable? LastOf(Context cx)
        {
            return cx.obs[stms.Last()?.value() ?? -1L] as Executable;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return Calls(stms, defpos, cx);
        }
        /// <summary>
        /// _Obey a Compound Statement.
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            return ObeyList(stms, "", cx);
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (NestedStatement)base._Replace(cx, so, sv);
            var ns = cx.ReplacedLl(stms);
            if (ns != stms)
                r += (cx, Stms, ns);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append('(');
            var cc = "";
            for (var b = stms.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cc); cc = ";";
                    sb.Append(Uid(p));
                }
            sb.Append(')');
            return sb.ToString();
        }
    }
    internal class PreparedStatement : Executable
    {
        internal const long
            QMarks = -396,  // CList<long> QlValue
            Target = -397; // Executable
        internal CList<long> qMarks =>
           (CList<long>?)mem[QMarks] ?? CList<long>.Empty;
        internal Executable? target => (Executable?)mem[Target];
        public PreparedStatement(Context cx,long nst)
            : base(cx.GetUid(), _Mem(cx) + (QMarks, cx.qParams) + (_Framing, new Framing(cx,nst)))
        { }
        protected PreparedStatement(long dp,BTree<long,object> m)
            :base(dp,m)
        { }
        static BTree<long,object> _Mem(Context cx)
        {
            var r = BTree<long, object>.Empty;
            if (cx.exec != null)
                r += (Target, cx.exec);
            return r;
        }
        public static PreparedStatement operator +(PreparedStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (PreparedStatement)et.New(m + x);
        }

        public static PreparedStatement operator +(PreparedStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == QMarks)
                m += (_Depth, cx._DepthLl((CList<long>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (PreparedStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new PreparedStatement(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new PreparedStatement(dp, m);
        }
        public override Context _Obey(Context cx)
        {
            if (target == null)
                return cx;
            return ((Executable)target.Instance(defpos,cx))._Obey(cx);
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (PreparedStatement)base._Replace(cx, so, sv);
            var nq = cx.ReplacedLl(qMarks);
            if (nq!=qMarks)
                r +=(cx, QMarks, nq);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Target: ");sb.Append(target);
            var cm = "";
            sb.Append(" Params: ");
            for (var b = qMarks.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cm); cm = ","; sb.Append(Uid(p));
                }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A local variable declaration.
    /// 
    /// </summary>
	internal class LocalVariableDec : Executable
    {
        internal const long
            Init = -97; // long QlValue
        /// <summary>
        /// Default initialiser
        /// </summary>
        public long init => (long)(mem[Init]??-1L);
        public long vbl => (long)(mem[AssignmentStatement.Vbl]??-1L);
        /// <summary>
        /// Constructor: a new local variable
        /// </summary>
        public LocalVariableDec(long dp, QlValue v, BTree<long,object>?m=null)
         : base(dp, (m??BTree<long, object>.Empty) + (Label, v.name??"")
          + (AssignmentStatement.Vbl, v.defpos))
        { }
        protected LocalVariableDec(long dp, BTree<long, object> m) : base(dp, m) { }
        public static LocalVariableDec operator +(LocalVariableDec et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (LocalVariableDec)et.New(m + x);
        }

        public static LocalVariableDec operator +(LocalVariableDec e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (LocalVariableDec)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new LocalVariableDec(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new LocalVariableDec(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nb = cx.Fix(vbl);
            if (nb != vbl)
                r += (AssignmentStatement.Vbl, nb);
            var ni = cx.Fix(init);
            if (init != ni)
                r += (Init, ni);
            return r;
        }
        internal override TypedValue _Eval(Context cx)
        {
            return cx.FindCx(defpos).values[defpos]??TNull.Value;
        }
        /// <summary>
        /// Execute the local variable declaration, by adding the local variable to the activation (overwrites any previous)
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = (Activation)cx;
            a.exec = this;
            var vb = (QlValue)(cx.obs[vbl] ?? throw new PEException("PE1101"));
            TypedValue tv = cx.obs[init]?.Eval(cx)??vb.domain.defaultValue;
            a.bindings += (defpos, tv.dataType); // local variables need special handling
            cx.AddValue(vb, tv); // We expect a==ac, but if not, tv will be copied later
            return cx;
        }
        internal override CTree<long, bool> Needs(Context context, long rs)
        {
            return CTree<long, bool>.Empty;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (LocalVariableDec)base._Replace(cx, so, sv);
            var ni = ((QlValue?)cx.obs[init])?.Replace(cx,so,sv)?.defpos ;
            if (ni!=init && ni is not null)
                r += (Init, ni);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(label); sb.Append(' '); sb.Append(Uid(defpos));
            return sb.ToString();
        }
	}
    /// <summary>
    /// A procedure formal parameter has mode and valueType info
    /// 
    /// </summary>
    internal class FormalParameter : QlValue
    {
        internal const long
            ParamMode = -98, // Qlx
            Result = -99; // Qlx
        /// <summary>
        /// The mode of the parameter: IN, OUT or INOUT
        /// </summary>
		public Qlx paramMode => (Qlx)(mem[ParamMode] ?? Qlx.IN);
        /// <summary>
        /// The valueType mode of the parameter: RESULT or NO
        /// </summary>
		public Qlx result => (Qlx)(mem[Result] ?? Qlx.NO);
        /// <summary>
        /// Constructor: a procedure formal parameter from the parser
        /// </summary>
        /// <param name="m">The mode</param>
		public FormalParameter(long vp, Qlx m, string n,Domain dt)
            : base(vp, new BTree<long, object>(ParamMode, m)+(ObInfo.Name,n)
                  +(Val,vp)+(_Domain,dt))
        { }
        protected FormalParameter(long dp,BTree<long, object> m) : base(dp,m) { }

        public static FormalParameter operator +(FormalParameter et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (FormalParameter)et.New(m + x);
        }

        public static FormalParameter operator +(FormalParameter e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (FormalParameter)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new FormalParameter(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new FormalParameter(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var vl = cx.Fix(val);
            if (vl != val)
                r += (QlValue.Val, vl);
            return r;
        }
        internal override QlValue Having(Context c, Domain dm, long ap)
        {
            return this;
        }
        internal override bool KnownBy(Context cx, RowSet q, bool ambient=false)
        {
            return true;
        }
        internal override bool KnownBy<V>(Context cx, CTree<long,V> cs, bool ambient=false)
        {
            return true;
        }
        internal override TypedValue _Eval(Context cx)
        {
            return cx.values[defpos]??TNull.Value;
        }
        internal override CTree<long, bool> Needs(Context context, long rs)
        {
            return CTree<long, bool>.Empty;
        }
        internal override string ToString(string sg,Remotes rf,CList<long> cs,
            CTree<long, string> ns, Context cx)
        {
            return Eval(cx).ToString();
        }
        /// <summary>
        /// A readable version of the ProcParameter
        /// </summary>
        /// <returns></returns>
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (mem.Contains(ParamMode)) { sb.Append(' '); sb.Append(paramMode); }
            if (mem.Contains(Result)) { sb.Append(' '); sb.Append(result); }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A local cursor
    /// 
    /// </summary>
    internal class CursorDeclaration : LocalVariableDec
    {
        internal const long
            CS = FetchStatement.Cursor; // long SqlCursor
        /// <summary>
        /// The specification for the cursor
        /// </summary>
        public long cs => (long)(mem[CS] ?? -1L);
        /// <summary>
        /// Constructor:
        /// </summary>
        /// <param name="cx">the context</param>
        /// <param name="i">The name</param>
        /// <param name="c">The cursor specification</param>
        public CursorDeclaration(long dp, SqlCursor sc,RowSet c) 
            : base(dp,sc, new BTree<long, object>(CS,c.defpos)+(_Domain,c)) 
        { }
        protected CursorDeclaration(long dp, BTree<long, object> m) : base(dp, m) { }
        public static CursorDeclaration operator +(CursorDeclaration et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (CursorDeclaration)et.New(m + x);
        }

        public static CursorDeclaration operator +(CursorDeclaration e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (CursorDeclaration)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new CursorDeclaration(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new CursorDeclaration(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nc = cx.Fix(cs);
            if (nc != cs)
                r += (CS, nc);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return cx.obs[cs]?.Calls(defpos, cx)??false;
        }
        /// <summary>
        /// Instantiate the cursor
        /// </summary>
        /// <param name="cx">The context</param>
        public override Context _Obey(Context cx)
        {
            var cu = cx.obs[cs];
            if (cu is not null)
                cx.AddValue(cu, cu.Eval(cx));
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (CursorDeclaration)base._Replace(cx, so, sv);
            var nc = cx.obs[cs]?.Replace(cx, so, sv)?.defpos;
            if (nc != cs && nc is not null)
                r +=(cx, CS, nc);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" cs=");sb.Append(Uid(cs));
            return sb.ToString();
        }

    }
    /// <summary>
    /// An Exception handler for a stored procedure
    /// 
    /// </summary>
	internal class HandlerStatement : Executable
	{
        internal const long
            Action = -100, // long Executable
            Conds = -101, // BList<string>
            HType = -102; // Qlx
        /// <summary>
        /// The handler type: CONTINUE, EXIT, or UNDO
        /// </summary>
		public Qlx htype => (Qlx)(mem[HType]??Qlx.EXIT);
        /// <summary>
        /// A tree of condition names, SQLSTATE codes, "SQLEXCEPTION", "SQLWARNING", or "NOT_FOUND"
        /// </summary>
		public BList<string> conds => 
            (BList<string>?)mem[Conds]?? BList<string>.Empty;
        /// <summary>
        /// The statement to execute when one of these conditions happens
        /// </summary>
        public long action => (long)(mem[Action]??-1L);
        /// <summary>
        /// Constructor: a handler statement for a stored procedure
        /// </summary>
        /// <param name="t">CONTINUE, EXIT or UNDO</param>
		public HandlerStatement(long dp, Qlx t, string n)
            : base(dp, BTree<long, object>.Empty + (HType, t) + (ObInfo.Name, n)) { }
        protected HandlerStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static HandlerStatement operator +(HandlerStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (HandlerStatement)et.New(m + x);
        }

        public static HandlerStatement operator +(HandlerStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (HandlerStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new HandlerStatement(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new HandlerStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var na = cx.Fix(action);
            if (na != action)
                r += (Action, na);
            return r;
        }
        /// <summary>
        /// Obeying the handler declaration means installing the handler for each condition
        /// </summary>
        /// <param name="tr">The transaction</param>
		public override Context _Obey(Context cx)
		{
            cx.exec = this;
            var a = (LabelledActivation)cx;
            a.saved = new ExecState(cx,cx.tr??throw new PEException("PE49204"));
            for (var c =conds.First();c is not null;c=c.Next())
                if (c.value() is string h)
				a.exceptions+=(h,new Handler(this,a));
            return cx;
		}
        internal override bool Calls(long defpos, Context cx)
        {
            return cx.obs[action]?.Calls(defpos, cx)??false;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (HandlerStatement)base._Replace(cx, so, sv);
            var na = ((Executable?)cx.obs[action])?.Replace(cx, so, sv)?.defpos;
            if (na != action && na is not null)
                r +=(cx, Action, na);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(' ');sb.Append(htype.ToString());
            for (var b=conds.First();b is not null;b=b.Next())
            {
                sb.Append(' '); sb.Append(b.value());
            }
            sb.Append(" Action=");sb.Append(Uid(action));
            return sb.ToString();
        }

    }
    /// <summary>
    /// A Handler helps implementation of exception handling
    /// 
    /// </summary>
	internal class Handler : Executable
	{
        internal const long
            HDefiner = -103, // long Activation
            Hdlr = -104; // HandlerStatement
        /// <summary>
        /// The shared handler statement
        /// </summary>
		HandlerStatement? hdlr => (HandlerStatement?)mem[Hdlr];
        /// <summary>
        /// The activation that defined this
        /// </summary>
        long hdefiner =>(long)(mem[HDefiner]??-1L);
        /// <summary>
        /// Constructor: a Handler instance
        /// </summary>
        /// <param name="h">The HandlerStatement</param>
		public Handler(HandlerStatement h, Activation ad) 
            : base(ad.GetUid(), BTree<long, object>.Empty
            + (Hdlr, h) + (HDefiner, h.definer) + (Dependents,h.dependents))
        { }
        protected Handler(long dp, BTree<long, object> m) : base(dp, m) { }
        public static Handler operator +(Handler et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (Handler)et.New(m + x);
        }

        public static Handler operator +(Handler e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (Handler)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new Handler(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new Handler(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nh = hdlr?.Fix(cx);
            if (hdlr != nh && nh != null)
                r += (Hdlr, nh);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return hdlr?.Calls(defpos, cx)??false;
        }
        /// <summary>
        /// Execute the action part of the Handler Statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
                LabelledActivation? definer = null;
                for (Context? p = cx; definer == null && p != null; p = p.next)
                    if (p.cxid == hdefiner)
                        definer = p as LabelledActivation;
                if (hdlr?.htype == Qlx.UNDO)
                {
                    NestedStatement? cs = null;
                    for (Context? p = cx; cs == null && p != null; p = p.next)
                        cs = p.exec as NestedStatement;
                    if (cs != null && definer?.saved is ExecState es)
                    {
                        cx.db = es.mark;
                        cx.next = es.stack;
                    }
                }
                ((Executable?)cx.obs[hdlr?.action??-1L])?._Obey(cx);
                if (hdlr?.htype == Qlx.EXIT && definer?.next is Context nx)
                    return nx;
                var a = (LabelledActivation)cx;
                a.signal?.Throw(cx);
            return cx;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Hdef=");sb.Append(Uid(hdefiner));
            if (hdlr != null)
            {
                sb.Append(" Hdlr="); sb.Append(Uid(hdlr.defpos));
            }
            return sb.ToString();
        }

    }
    /// <summary>
    /// A Break statement for a stored procedure
    /// 
    /// </summary>
	internal class BreakStatement : Executable
	{
        /// <summary>
        /// Constructor: A break statement
        /// </summary>
        /// <param name="n">The label to break to</param>
		public BreakStatement(long dp,string? n) 
            : base(dp,(n==null)?BTree<long,object>.Empty:(BTree<long, object>.Empty+(Label,n)))
		{ }
        protected BreakStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static BreakStatement operator +(BreakStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (BreakStatement)et.New(m + x);
        }

        public static BreakStatement operator +(BreakStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (BreakStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new BreakStatement(defpos,m);
        }
        internal override DBObject New(long dp,BTree<long, object> m)
        {
            return new BreakStatement(dp, m);
        }
        /// <summary>
        /// Execute a break statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            cx.exec = this;
            if (label == "")
                return cx.SlideDown();
            for (Context? c = cx.next; c?.next != null; c = c.next)
                if (c is Activation ac && ac.label == label)
                {
                    cx = c;
                    break;
                }
            return cx;
        }
	}
    /// <summary>
    /// An assignment statement for a stored procedure
    /// 
    /// </summary>
	internal class AssignmentStatement : Executable
    {
        internal const long
            Vbl = -106; // long QlValue
        /// <summary>
        /// The left hand side of the assignment, checked for assignability
        /// </summary>
        public long vbl => (long)(mem[Vbl]??-1L);
        /// <summary>
        /// The right hand side of the assignment
        /// </summary>
		public long val => (long)(mem[QlValue.Val]??-1L);
        /// <summary>
        /// Constructor: An assignment statement from the parser
        /// </summary>
		public AssignmentStatement(long dp,DBObject vb,QlValue va) 
            : base(dp,BTree<long, object>.Empty+(Vbl,vb.defpos)+(QlValue.Val,va.defpos)+(Gql,GQL.LetStatement)
                  +(Dependents,CTree<long,bool>.Empty+(vb.defpos,true)+(va.defpos,true)))
        { }
        protected AssignmentStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static AssignmentStatement operator +(AssignmentStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (AssignmentStatement)et.New(m + x);
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new AssignmentStatement(defpos,m);
        }
        internal override DBObject New(long dp,BTree<long,object>m)
        {
            return new AssignmentStatement(dp,m);
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return (cx.obs[vbl]?.Calls(defpos, cx)??false) || 
                (cx.obs[val]?.Calls(defpos,cx)??false);
        }
        public override Context _Obey(Context cx)
        {
            cx.exec = this;
            var vb = cx._Ob(vbl);
            var dm = vb?.domain??Domain.Content;
            if (cx.obs[val] is DBObject va && va.Eval(cx) is TypedValue tv)
            {
                if (dm.elType is null && tv.dataType is SelectRowSet ss && ss.rowType[0] is long p)
                    tv = ss.First(cx)?[p] ??TNull.Value;
                if (vb is SqlValueExpr se && se.op == Qlx.DOT && cx._Ob(se.left)?.Eval(cx) is TNode tl
                    && cx._Ob(se.right) is QlInstance sc && tl.dataType is Table st
                    && st.representation[sc.sPos] is Domain cd
                    && cd.Coerce(cx, tv) is TypedValue v1)
                {
                    cx.Add(new Update(tl.tableRow, st.defpos, new CTree<long, TypedValue>(sc.sPos, v1),
                        cx.db.nextPos, cx));
                    cx.val = v1;
                }
                else if (vb is SqlField sf 
                    && ((cx._Ob(sf.from)?.Eval(cx) as TNode) ?? cx.values[sf.target] ?? cx.binding[sf.target]) is TNode nf
                    && nf.dataType is Table tf
                    && cx._Ob(tf.names[sf.name ?? ""].Item2) is TableColumn tc
                    && tc.domain.Coerce(cx, tv) is TypedValue v3)
                {
                    cx.Add(new Update(nf.tableRow, tf.defpos, new CTree<long, TypedValue>(tc.defpos, v3),
                        cx.db.nextPos, cx));
                    cx.val = v3;
                }
                else if (vb is SqlReview sr && sr.chain?[0] is Ident id && cx.names[id.ident].Item2 is long cp
                    && cx.values[cp] is TNode tn && sr.chain?[1] is Ident ci
                    && tn.dataType is Table tt && tt.names[ci.ident].Item2 is long cc
                    && tt.representation[cc] is Domain d4 && d4.Coerce(cx, tv) is TypedValue v4)
                {
                  //  Console.WriteLine("Review at run time for " + id.ident + '.' + Uid(id.uid));
                    cx.Add(new Update(tn.tableRow, tt.defpos, new CTree<long, TypedValue>(cc, v4),
                        cx.db.nextPos, cx));
                    cx.val = v4;
                }
                else if (dm != Domain.Content && dm != Domain.Null && dm.Coerce(cx, tv) is TypedValue v2)
                {
                    cx.values += (vb?.defpos ?? -1L, v2);
                    cx.val = v2;
                    if (vb is SqlField vf && cx.obs[vf.from] is SqlNewRow &&
                        cx.next?.next is TableActivation ta && ta.newRow is CTree<long, TypedValue> vs)
                    {
                        ta.values += (vf.defpos, v2);
                        ta.newRow += (vf.defpos, v2);
                        if (cx.next is TriggerActivation ga)
                            for (var b = ((Transaction)ga.db).physicals.First();
                                b != null; b = b.Next())
                                if (b.value() is Record r && r.tabledefpos == ta._trs.target)
                                    r.fields += (vf.defpos, v2);
                    }
                }
            }
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (AssignmentStatement)base._Replace(cx, so, sv);
            var nb = cx.obs[vbl]?.Replace(cx, so, sv)?.defpos;
            if (nb != vbl && nb is not null)
                r+=(Vbl, nb);
            var na = cx.obs[val]?.Replace(cx, so, sv)?.defpos;
            if (na != val && na is not null)
                r +=(QlValue.Val, na);  
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (vbl != -1L && val != -1L)
            {
                sb.Append(' '); sb.Append(Uid(vbl)); 
                sb.Append('='); sb.Append(Uid(val)); 
            } 
            return sb.ToString();
        }
	}
    /// <summary>
    /// A multiple assignment statement for a stored procedure.
    /// The right hand side must be row valued, and the left hand side is a
    /// tree of variable identifiers.
    /// 
    /// </summary>
    internal class MultipleAssignment : Executable
    {
        internal const long
            LhsType = -107, // Domain
            List = -108, // CList<long> QlValue
            Rhs = -109; // long QlValue
        /// <summary>
        /// The tree of identifiers
        /// </summary>
        internal CList<long> list => (CList<long>?)mem[List]??CList<long>.Empty;
        /// <summary>
        /// The row type of the lefthand side, used to coerce the given value 
        /// </summary>
        Domain lhsType => (Domain)(mem[LhsType]??Domain.Null);
        /// <summary>
        /// The row-valued right hand side
        /// </summary>
        public long rhs => (long)(mem[Rhs]??-1L);
        /// <summary>
        /// Constructor: A new multiple assignment statement from the parser
        /// </summary>
        public MultipleAssignment(long dp,Context cx,BList<Ident>ls,QlValue rh) : 
            base(dp,_Mem(cx,ls,rh))
        { }
        protected MultipleAssignment(long dp, BTree<long, object> m) : base(dp, m) { }
        static BTree<long,object> _Mem(Context cx,BList<Ident> lh,QlValue rg)
        {
            var dm = rg.domain ?? Domain.Null;
            var r = new BTree<long, object>(Rhs, rg.defpos);
            r += (Gql, GQL.LetStatement);
            var ls = CList<long>.Empty;
            for (var b = lh.First(); b != null; b = b.Next())
                if (b.value() is Ident id && cx.obs[id.uid] is QlValue v
                            && v.domain is Domain vd)
                {
                    dm = dm.Constrain(cx, id.uid, vd);
                    ls += v.defpos;
                }
            return r +(List,ls)+(LhsType,rg);
        }
        public static MultipleAssignment operator +(MultipleAssignment et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (MultipleAssignment)et.New(m + x);
        }

        public static MultipleAssignment operator +(MultipleAssignment e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == List)
                m += (_Depth, cx._DepthLl((CList<long>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (MultipleAssignment)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new MultipleAssignment(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new MultipleAssignment(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nt = (Domain)lhsType.Fix(cx);
            if (nt != lhsType)
                r += (LhsType, nt);
            var nl = cx.FixLl(list);
            if (nl != list)
                r += (List, nl);
            var nr = cx.Fix(rhs);
            if (nr != rhs)
                r += (Rhs, nr);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return cx.obs[rhs]?.Calls(defpos, cx)??false;
        }
        /// <summary>
        /// Execute the multiple assignment
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = cx; // from the top of the stack each time
            a.exec = this;
            if (cx.obs[rhs] is QlValue sv)
            {
                TRow r = (TRow)sv.Eval(cx);
                for (int j = 0; j < r.Length; j++)
                    if (list[j] is long p)
                        cx.values += (p, r[j] ?? TNull.Value);
            }
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (MultipleAssignment)base._Replace(cx, so, sv);
            var nd = (Domain)lhsType.Replace(cx, so, sv);
            if (nd != lhsType && nd is not null)
                r += (LhsType, nd);
            var nl = cx.ReplacedLl(list);
            if (nl != list)
                r+=(cx, List, nl);
            var na = ((QlValue?)cx.obs[rhs])?.Replace(cx, so, sv)?.defpos;
            if (na != rhs && na is not null)
                r+= (cx, Rhs, na);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" LhsType: "); sb.Append(lhsType.rowType);
            var cm = " Lhs: ";
            for (var b = list.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cm); cm = ",";
                    sb.Append(Uid(p));
                }
            sb.Append(" Rhs="); sb.Append(Uid(rhs));
            return sb.ToString();
        }
    }
    /// <summary>
    /// A treament statement. Changing the domain of the current row (from _From)
    /// will move the row into a subtype table. nd must be a subtype of _From.
    /// </summary>
    internal class TreatAssignment : Executable
    {
        /// <summary>
        /// Constructor: A new treat assignment statement from the parser
        /// </summary>
        public TreatAssignment(long dp, Table nd) :
            base(dp, new BTree<long,object>(_Domain,nd))
        { }
        protected TreatAssignment(long dp, BTree<long, object> m) : base(dp, m) { }
        public static TreatAssignment operator +(TreatAssignment et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (TreatAssignment)et.New(m + x);
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new TreatAssignment(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new TreatAssignment(dp, m);
        }
        /// <summary>
        /// Execute the treatment: reparse the values of this row and add it to the new domain table.
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = cx; 
            a.exec = this;
            return cx;
        }
    }
    /// <summary>
    /// A return statement for a stored procedure or function
    /// 
    /// </summary>
	internal class ReturnStatement : Executable
    {
        internal const long
            Ret = -110; // long QlValue
        /// <summary>
        /// The return value
        /// </summary>
		public long ret => (long)(mem[Ret] ?? -1L);
        //    public long valueType => (long)(mem[SqlInsert.Value] ??-1L);
        /// <summary>
        /// Constructor: a return statement from the parser
        /// </summary>
        public ReturnStatement(long dp, Context cx, Domain xp, QlValue v) : base(dp,
            new BTree<long, object>(Ret, v.defpos) + (_Domain,xp)+ (Gql, GQL.PrimitiveResultStatement))
        {
            cx.Add(v + (RowSet._Scalar, xp.kind != Qlx.TABLE));
        }
        protected ReturnStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static ReturnStatement operator +(ReturnStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (ReturnStatement)et.New(m + x);
        }

        public static ReturnStatement operator +(ReturnStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (ReturnStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new ReturnStatement(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new ReturnStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nr = cx.Fix(ret);
            if (nr != ret)
                r += (Ret, nr);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return cx.obs[ret]?.Calls(defpos, cx)??false;
        }
        /// <summary>
        /// Execute the return statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            if (cx.GetCalledActivation() is not Activation a) // from the top of the stack each time
                return cx;
            a.exec = this;
            a.val = cx.obs[ret]?.Eval(cx) ?? TNull.Value;
            if (a.val is TRow tr && domain.kind==Qlx.TYPE)
                a.val = new TRow(domain,tr.values);
            cx = a.SlideDown();
            if (cx.result is ExplicitRowSet es && es.CanTakeValueOf(a.val.dataType))
            {
                es += (cx.GetUid(), a.val);
                cx.obs += (cx.result.defpos, es);
                cx.result = es;
                cx.lastret = es;
            }
            return cx;
		}
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (ReturnStatement)base._Replace(cx, so, sv);
            var nr = ((QlValue?)cx.obs[ret])?.Replace(cx, so, sv)?.defpos;
            if (nr != (cx.done[ret]?.defpos ?? ret) && nr is not null)
                r+=(cx, Ret, nr);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" -> ");sb.Append(Uid(ret));
            if (valueType.kind!=Qlx.Null)
            {
                sb.Append(" Result ");sb.Append(valueType);
            }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A Case statement for a stored procedure
    /// 
    /// </summary>
    internal class SimpleCaseStatement : Executable
    {
        internal const long
            _Operand = -112, // long QlValue
            Whens = -113; // CList<long> WhenPart
        /// <summary>
        /// The test expression
        /// </summary>
        public long operand => (long)(mem[_Operand]??-1L);
        /// <summary>
        /// A tree of when parts
        /// </summary>
        public CList<long> whens => (CList<long>?)mem[Whens]?? CList<long>.Empty;
        /// <summary>
        /// An else part
        /// </summary>
        public CList<long> els => (CList<long>?)mem[ConditionalStatement.Else]?? CList<long>.Empty;
        /// <summary>
        /// Constructor: a case statement from the parser
        /// </summary>
        public SimpleCaseStatement(long dp,QlValue op,BList<WhenPart> ws,
            Executable ss) : 
            base(dp,_Mem(op,ws,ss)+(Gql,GQL.CaseExpression))
        { }
        protected SimpleCaseStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        static BTree<long, object> _Mem(QlValue op, BList<WhenPart> ws,
            Executable ss)
        {
            var r = new BTree<long, object>(_Operand, op.defpos);
            var wl = CList<CList<long>>.Empty;
            for (var b = ws.First(); b != null; b = b.Next())
                if (b.value() is WhenPart w)
                    wl += new CList<long>(w.defpos);
            r += (ConditionalStatement.Else, ss);
            return r + (Whens, wl);
        }
        public static SimpleCaseStatement operator +(SimpleCaseStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (SimpleCaseStatement)et.New(m + x);
        }

        public static SimpleCaseStatement operator +(SimpleCaseStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == ConditionalStatement.Else || p == Whens)
                m += (_Depth, cx._DepthLl((CList<long>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (SimpleCaseStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new SimpleCaseStatement(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new SimpleCaseStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var ne = cx.FixLl(els);
            if (ne != els)
                r += (ConditionalStatement.Else, ne);
            var no = cx.Fix(operand);
            if (no != operand)
                r += (_Operand, no);
            var nw = cx.FixLl(whens);
            if (nw != whens)
                r += (Whens, nw);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            for (var b = whens.First(); b != null; b = b.Next())
                if (b.value() is long p && (cx.obs[p]?.Calls(defpos, cx)??false))
                    return true;
            return Calls(els,defpos,cx) || (cx.obs[operand]?.Calls(defpos,cx)??false);
        }
        /// <summary>
        /// Execute the case statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = cx; // from the top of the stack each time
            a.exec = this;
            for (var c = whens.First(); c is not null; c = c.Next())
                if (cx.obs[operand] is QlValue sv && sv.Matches(cx) == true
                    && c.value() is long p && cx.obs[p] is WhenPart w)
                    return ObeyList(w.stms,"",cx);
            var eb = els?.First();
            if (cx.obs[eb?.value()??-1L] is Executable ee)
                cx = ee._Obey(cx);
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (SimpleCaseStatement)base._Replace(cx, so, sv);
            var no = ((QlValue?)cx.obs[operand])?.Replace(cx, so, sv)?.defpos;
            if (no != (cx.done[operand]?.defpos ?? operand) && no is not null)
                r+=(cx, _Operand, no);
            var nw = cx.ReplacedLl(whens);
            if (nw != whens)
                r +=(cx, Whens, nw);
            var ne = cx.ReplacedLl(els);
            if (ne != els)
                r+=(cx, ConditionalStatement.Else, ne);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Operand: "); sb.Append(Uid(operand));
            var cm = " Whens: ";
            for (var b = whens.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cm); cm = ";";
                    sb.Append(Uid(p));
                }
            cm = " Else: ";
            for (var b = els.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cm); cm = ";";
                    sb.Append(Uid(p));
                }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A searched case statement
    /// 
    /// </summary>
	internal class SearchedCaseStatement : Executable
	{
        /// <summary>
        /// A tree of when parts
        /// </summary>
		public CList<long> whens => (CList<long>?)mem[SimpleCaseStatement.Whens]??CList<long>.Empty;
        /// <summary>
        /// An else part
        /// </summary>
		public CList<long> els => (CList<long>?)mem[ConditionalStatement.Else]?? CList<long>.Empty;
        /// <summary>
        /// Constructor: a searched case statement from the parser
        /// </summary>
		public SearchedCaseStatement(long dp,BList<WhenPart>ws,Executable ss) 
            : base(dp,_Mem(ws,ss)+(Gql,GQL.CaseExpression))
        {  }
        protected SearchedCaseStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        static BTree<long,object> _Mem(BList<WhenPart>ws,Executable ss)
        {
            var r = new BTree<long, object>(ConditionalStatement.Else, ss);
            var wl = CList<long>.Empty;
            for (var b = ws.First(); b != null; b = b.Next())
                if (b.value() is WhenPart w)
                    wl += w.defpos;
            return r + (SimpleCaseStatement.Whens,wl);
        }
        public static SearchedCaseStatement operator +(SearchedCaseStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (SearchedCaseStatement)et.New(m + x);
        }

        public static SearchedCaseStatement operator +(SearchedCaseStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (SearchedCaseStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new SearchedCaseStatement(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new SearchedCaseStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var ne = cx.FixLl(els);
            if (ne != els)
                r += (ConditionalStatement.Else, ne);
            var nw = cx.FixLl(whens);
            if (nw != whens)
                r += (SimpleCaseStatement.Whens, nw);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            for (var b = whens.First(); b != null; b = b.Next())
                if (b.value() is long p && (cx.obs[p]?.Calls(defpos, cx)??false))
                    return true;
            return Calls(els, defpos, cx);
        }
        /// <summary>
        /// Execute a searched case statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        /// 
        public override Context _Obey(Context cx)
        {
            var a = cx; // from the top of the stack each time
            a.exec = this;
            for (var c = whens.First(); c != null; c = c.Next())
                if (c.value() is long p && cx.obs[p] is WhenPart w
                    && ((QlValue?)cx.obs[w.cond])?.Matches(cx) == true)
                    return ObeyList(w.stms,"",cx);
            var eb = els?.First();
            if (cx.obs[eb?.value() ?? -1L] is Executable ee)
                cx = ee.Obey(cx);
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (SearchedCaseStatement)base._Replace(cx, so, sv);
            var nw = cx.ReplacedLl(whens);
            if (nw != whens)
                r+=(cx, SimpleCaseStatement.Whens, nw);
            var ne = cx.ReplacedLl(els);
            if (ne != els)
                r+=(cx, ConditionalStatement.Else, ne);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            var cm = " Whens: ";
            for (var b = whens.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cm); cm = ";";
                    sb.Append(Uid(p));
                }
            cm = " Else: ";
            for (var b = els.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cm); cm = ";";
                    sb.Append(Uid(p));
                }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A when part for a searched case statement or trigger action
    /// 
    /// </summary>
	internal class WhenPart :Executable
	{
        internal const long
            Cond = -114; // long QlValue or -1L
        /// <summary>
        /// A search condition for the when part
        /// </summary>
		public long cond => (long)(mem[Cond]??-1L);
        /// <summary>
        /// a tree of statements
        /// </summary>
		public CList<long> stms =>(CList<long>?)mem[NestedStatement.Stms]?? CList<long>.Empty;
        /// <summary>
        /// Constructor: A searched when part from the parser
        /// </summary>
        /// <param name="v">A search condition</param>
        /// <param name="s">A tree of statements for this when</param>
        public WhenPart(long dp,QlValue? v, Executable s) 
            : base(dp, _Mem(v,s) + (Gql,s.gql))
        { }
        protected WhenPart(long dp, BTree<long, object> m) : base(dp, m) { }
        static BTree<long,object> _Mem(QlValue? v, Executable s)
        {
            var m = BTree<long, object>.Empty;
            if (v is QlValue q)
                m += (Cond, q);
            if (s is NestedStatement sa)
                m += (NestedStatement.Stms, sa.stms);
            return m;
        }
        public static WhenPart operator +(WhenPart et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (WhenPart)et.New(m + x);
        }

        public static WhenPart operator +(WhenPart e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == NestedStatement.Stms)
                m += (_Depth, cx._DepthLl((CList<long>) o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (WhenPart)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new WhenPart(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new WhenPart(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nc = cx.Fix(cond);
            if (cond != nc)
                r += (Cond, nc);
            var ns = cx.FixLl(stms);
            if (ns != stms)
                r += (NestedStatement.Stms, ns);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return Calls(stms,defpos,cx) || (cx.obs[cond]?.Calls(defpos, cx)??false);
        }
        public override Context _Obey(Context cx)
        {
            return ObeyList(stms, "", cx);
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (WhenPart)base._Replace(cx, so, sv);
            var no = ((QlValue?)cx.obs[cond])?.Replace(cx, so, sv)?.defpos;
            if (no != (cx.done[cond]?.defpos ?? cond) && no is not null)
                r+=(cx, Cond, no);
            var nw = cx.ReplacedLl(stms);
            if (nw != stms)
                r+=(cx, NestedStatement.Stms, nw);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (cond!=-1L)
                sb.Append(" Cond: ");sb.Append(Uid(cond));
            sb.Append(" Stms: ");
            var cm = "(";
            for (var b = stms.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cm); cm = ",";
                    sb.Append(Uid(p));
                }
            sb.Append(')');
            return sb.ToString();
        }
    }
    internal class CompositeQueryStatement : QueryStatement
    {
        public Qlx op => (Qlx)(mem[SqlValueExpr.Op] ?? Qlx.NO);
        public long left => (long)(mem[QlValue.Left] ?? -1L); // ROWSET
        public long right => (long)(mem[QlValue.Right] ?? -1L); // EXECUTABLE
        public CompositeQueryStatement(long dp, Context cx, Qlx opr, long lf, long rg)
            : this(dp, _Mem(cx, dp, opr, lf, rg))
        { }
        static BTree<long, object> _Mem(Context cx, long dp, Qlx opr, long lf, long rg)
        {
            var r = BTree<long, object>.Empty + (Gql, GQL.CompositeQueryStatement)
                  + (QlValue.Left, lf) + (QlValue.Right, rg) + (SqlValueExpr.Op, opr);
            var re = cx.GetUid();
            r += (Result, re);
            if (cx.obs[lf] is not RowSet fl || cx.result is not RowSet fr)
                throw new DBException("42000");
            // We need to identify what to do with these factors,
            // making reasonable efforts to make them compatible.
            // (We prepare for this by ensuring build properties are remembered by rowsets)
            // In the end we want them to agree on domain including ordering
            // Common aggregations and limits are applied to the result
            // Return statement, ordering, limits on one factor apply to both
            // Limit, offset if given on both factors may differ
            var lt = fl.rowType;
            var ls = fl.representation;
            var lo = fl.rowOrder;
            var la = fl.aggs;
            var lz = (int)(fl.mem[RowSetSection.Size] ?? 0);
            var lk = (int)(fl.mem[RowSetSection.Offset] ?? 0);
            var ln = fl.names;
            var lp = CTree<long, int>.Empty;
            for (var b = lt.First(); b != null; b = b.Next())
                lp += (b.value(), b.key());
            var li = CTree<string, bool>.Empty;
            var lc = CTree<string, int>.Empty;
            for (var b = ln.First(); b != null; b = b.Next())
            {
                lc += (b.key(), lp[b.value().Item2]);
                li += (b.key(), true);
            }
            var rt = fr.rowType;
            var rs = fr.representation;
            var ro = fr.rowOrder;
            var ra = fr.aggs;
            var rz = (int)(fr.mem[RowSetSection.Size] ?? 0);
            var rk = (int)(fr.mem[RowSetSection.Offset] ?? 0);
            var rn = fr.names;
            var rp = CTree<long, int>.Empty;
            for (var b = rt.First(); b != null; b = b.Next())
                rp += (b.value(), b.key());
            var ri = CTree<string, bool>.Empty;
            var rc = CTree<string, int>.Empty;
            for (var b = rn.First(); b != null; b = b.Next())
                rc += (b.key(), rp[b.value().Item2]);
            if (lc.CompareTo(rc) != 0) // the match is not exact
            {
                // is it just the column positions? if so, change the _inner
                if (li.CompareTo(ri) == 0)
                {
                    rt = lt;
                    cx.obs += (rg, fr + (Domain.RowType, rt));
                    rc = lc;
                }
            }
            // At this stage the factors have the same Domain fr. Make sure ordering is okay
            if (ro.Length < fr.Length)
            {
                fr = fr.Sort(cx, fr, true);
                cx.Add(fr);
                r += (QlValue.Right, fr.defpos);
                ro = fr;
            }
            if (lo.Length < fl.Length)
            {
                fl = fl.Sort(cx, fl, true);
                cx.Add(fl);
                r += (QlValue.Left, fl.defpos);
                lo = fr;
            }
            // At this stage they must agree on rowType, representation, ordering, names
            var er = opr switch
            { Qlx.UNION => "22104", Qlx.INTERSECT => "22105", Qlx.EXCEPT => "22106", _ => "42000" };
            if (lc.CompareTo(rc) != 0)
            {
                var lb = lt.First();
                var rb = rt.First();
                for (; lb != null && rb != null; lb = lb.Next(), rb = rb.Next())
                    if (ls[lb.value()]?.kind != rs[rb.value()]?.kind)
                        throw new DBException(er);
                if (lb != null || rb != null) throw new DBException(er);
                lb = lo.rowType.First();
                rb = ro.rowType.First();
                for (; lb != null && rb != null; lb = lb.Next(), rb = rb.Next())
                    if (lo.representation[lb.value()]?.kind != ro.representation[rb.value()]?.kind)
                        throw new DBException(er);
                if (lb != null || rb != null) throw new DBException(er);
            }
            var cr = new CompositeRowSet(re, cx, fr, fl, fr, true, opr);
            cx.Add(cr);
            return r;
        }
        protected CompositeQueryStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new CompositeQueryStatement(dp,m);
        }
        public static CompositeQueryStatement operator +(CompositeQueryStatement cs, (long, object) x)
        {
            return (CompositeQueryStatement)cs.New(cs.defpos, cs.mem + x);
        }
        public override Context _Obey(Context cx)
        {
            var rl = (cx.obs[left] as RowSet) ?? throw new DBException("42105");
            var er = (cx.obs[right] as Executable) ?? throw new DBException("42105");
            cx = er._Obey(cx) ?? throw new DBException("42105");
            var rr = cx.result as RowSet ?? throw new DBException("42105");
            cx.result = new CompositeRowSet(cx.GetUid(), cx, rl, rl, rr, true, op);
            var bl = BList<(long, TRow)>.Empty;
            for (var b = (cx.result as RowSet)?.First(cx); b != null; b = b.Next(cx))
                bl += (b._pos, b);
            var r = new ExplicitRowSet(0L, defpos, cx, rl, bl) + (ObInfo._Names, rl.names);
            cx.result = r;
            cx.Add(r);
            return cx;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(' '); sb.Append(op);
            sb.Append(" Left: "); sb.Append(Uid(left));
            sb.Append(" Right: "); sb.Append(Uid(right));
            return sb.ToString();
        }
    }
	internal class ConditionalStatement : Executable
	{
        internal const long
            Else = -116, // Executable
            Elsif = -117, // CList<long> (SQL IF)
            Search = -118, // long QlValue
            Then = -119; // Executable
        /// <summary>
        /// The test condition
        /// </summary>
		public long search => (long)(mem[Search]??-1L);
        /// <summary>
        /// The then statements
        /// </summary>
		public Executable then => (Executable)(mem[Then]?? EmptyStatement.Empty);
        /// <summary>
        /// The elsif parts (only for SQL version)
        /// </summary>
		public CList<long> elsif => (CList<long>)(mem[Elsif] ?? CList<long>.Empty);
        /// <summary>
        /// The else part
        /// </summary>
		public Executable els => (Executable)(mem[Else] ?? EmptyStatement.Empty);
        /// <summary>
        /// Constructor: an if-then-else statement from the parser
        /// </summary>
		public ConditionalStatement(long dp,QlValue se, Executable th, CList<long> ei, Executable el) 
            : base(dp,new BTree<long, object>(Search,se.defpos) +(Then,th) +(Elsif,ei) + (Else,el)
                  +(Gql,GQL.ConditionalStatement))
		{}
        protected ConditionalStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static ConditionalStatement operator +(ConditionalStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (ConditionalStatement)et.New(m + x);
        }

        public static ConditionalStatement operator +(ConditionalStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p==Elsif)
                m += (_Depth, cx._DepthLl((CList<long>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (ConditionalStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new ConditionalStatement(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new ConditionalStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nt = (Executable)then.Fix(cx);
            if (nt != then)
                r += (Then, nt);
            var ns = cx.Fix(search);
            if (ns != search)
                r += (Search, ns);
            var ne = els.Fix(cx);
            if (ne!=els)
                r += (Else, ne);
            var ni = cx.FixLl(elsif);
            if (ni != elsif)
                r += (Elsif, ni);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return then.Calls(defpos, cx)||Calls(elsif,defpos,cx)||els.Calls(defpos,cx);
        }
        /// <summary>
        /// _Obey an if-then-else statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = (Activation)cx; 
            a.exec = this;
            if (((QlValue?)cx.obs[search])?.Matches(cx) == true)
                return then._Obey(cx);
            for (var g = elsif.First(); g != null; g = g.Next())
                if (g.value() is long p && cx.obs[p] is ConditionalStatement f
                    && ((QlValue?)cx.obs[f.search])?.Matches(cx) == true)
                    return f.then._Obey(cx);
            return els._Obey(cx);
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (ConditionalStatement)base._Replace(cx, so, sv);
            var no = ((QlValue?)cx.obs[search])?.Replace(cx, so, sv)?.defpos;
            if (no != (cx.done[search]?.defpos ?? search) && no is not null)
                r+=(cx, Search, no);
            var nt = (Executable)then._Replace(cx,so,sv);
            if (nt != then)
                r+=(cx, Then, nt);
            var ni = cx.ReplacedLl(elsif);
            if (ni != elsif)
                r+=(cx, Elsif, ni);
            var ne = els._Replace(cx,so,sv);
            if (ne != els)
                r+=(cx, Else, ne);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Operand="); sb.Append(Uid(search));
            var cm = " Then: ";sb.Append(Uid(then.defpos));
            cm = " ElsIf: ";
            for (var b = elsif.First(); b != null; b = b.Next())
                    if (b.value() is long p)
                {
                    sb.Append(cm); cm = ";";
                    sb.Append(Uid(p));
                }
            cm = " Else: "; sb.Append(Uid(els.defpos));
            return sb.ToString();
        }
    }
    
    internal class XmlNameSpaces : Executable
    {
        internal const long
            Nsps = -120; // CTree<string,string>
        /// <summary>
        /// A tree of namespaces to be added
        /// </summary>
        public CTree<string, string> nsps => (CTree<string,string>?)mem[Nsps]
            ??CTree<string,string>.Empty;
        /// <summary>
        /// Constructor
        /// </summary>
        public XmlNameSpaces(long dp) : base(dp,BTree<long, object>.Empty) { }
        protected XmlNameSpaces(long dp, BTree<long, object> m) : base(dp, m) { }
        public static XmlNameSpaces operator +(XmlNameSpaces et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (XmlNameSpaces)et.New(m + x);
        }

        public static XmlNameSpaces operator +(XmlNameSpaces e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (XmlNameSpaces)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new XmlNameSpaces(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new XmlNameSpaces(dp, m);
        }
        /// <summary>
        /// Add the namespaces
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            for(var b=nsps.First();b!= null;b=b.Next())
                if (b.value() is string s)
                cx.nsps+=(b.key(),s);
            return cx;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            var cm = " ";
            for (var b = nsps.First(); b != null; b = b.Next())
            {
                sb.Append(cm); cm = ",";
                sb.Append(b.key()); sb.Append('=');
                sb.Append(b.value());
            }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A while statement for a stored proc/func
    /// 
    /// </summary>
	internal class WhileStatement : Executable
	{
        internal const long
            What = -123; // long Executable
        /// <summary>
        /// The search condition for continuing
        /// </summary>
		public long search => (long)(mem[ConditionalStatement.Search]??-1L);
        /// <summary>
        /// The statements to execute
        /// </summary>
		public long what => (long)(mem[What]??-1L);
        /// <summary>
        /// Constructor: a while statement from the parser
        /// </summary>
        internal WhileStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static WhileStatement operator +(WhileStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (WhileStatement)et.New(m + x);
        }

        public static WhileStatement operator +(WhileStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == What && o is long w)
                m += (_Depth, cx.obs[w]?.depth??1);
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (WhileStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new WhileStatement(defpos,m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new WhileStatement(dp, m);
        }
        /// <summary>
        /// Execute a while statement
        /// </summary>
        /// <param name="tr">the transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = (LabelledActivation)cx; 
            a.exec = this;
            var na = cx;
            while (na==cx && a.signal == null && ((QlValue?)cx.obs[search])?.Matches(cx)==true)
            {
                var lp = new LabelledActivation(cx, label ?? "") { cont = a, brk = a };
                if (cx.obs[what] is Executable we)
                    na = we._Obey(lp);
                if (na == lp)
                    na = cx;
                a = (LabelledActivation)na.SlideDown();
                a.signal = lp.signal;
            }
            return a;
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var ns = cx.Fix(search);
            if (ns != search)
                r += (ConditionalStatement.Search, ns);
            var nw = cx.Fix(what);
            if (nw != what)
                r += (What, nw);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return ((cx.obs[what] as Executable)?.Calls(defpos,cx)??false) 
                || (cx.obs[search]?.Calls(defpos, cx)??false);
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (WhileStatement)base._Replace(cx, so, sv);
            var no = ((QlValue?)cx.obs[search])?.Replace(cx, so, sv)?.defpos;
            if (no != (cx.done[search]?.defpos ?? search) && no is not null)
                r+=(cx, ConditionalStatement.Search, no);
            var nw = cx.Replaced(what);
            if (nw != what)
                r+=(cx, What, nw);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Operand="); sb.Append(Uid(search));
            sb.Append(' ');sb.Append(Uid(what));
            return sb.ToString();
        }
    }
    /// <summary>
    /// A repeat statement for a stored proc/func
    /// 
    /// </summary>
	internal class RepeatStatement : Executable
	{
        /// <summary>
        /// The condition for stopping
        /// </summary>
		public long search => (long)(mem[ConditionalStatement.Search]??-1L);
        /// <summary>
        /// The tree of statements to execute at least once
        /// </summary>
		public long what => (long)(mem[WhileStatement.What]??-1L);
        internal RepeatStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static RepeatStatement operator +(RepeatStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (RepeatStatement)et.New(m + x);
        }

        public static RepeatStatement operator +(RepeatStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == WhileStatement.What && o is long w)
                m += (_Depth, cx.obs[w]?.depth??1);
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (RepeatStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new RepeatStatement(defpos, m);
        }
       internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new RepeatStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var ns = cx.Fix(search);
            if (ns != search)
                r += (ConditionalStatement.Search, ns);
            var nw = cx.Fix(what);
            if (nw != what)
                r += (WhileStatement.What, nw);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return (cx.obs[what]?.Calls(defpos, cx)??false) || ((cx.obs[search]?.Calls(defpos,cx))??false);
        }
        /// <summary>
        /// Execute the repeat statement
        /// </summary>
        /// <param name="tr">the transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = (Activation)cx;
            a.exec = this;
            var act = new LabelledActivation(cx,label??"");
            for (; ;)
            {
                act = (LabelledActivation)(((cx.obs[what] as Executable)?._Obey(act))??act);
                act.signal?.Throw(act);
                if (((QlValue?)cx.obs[search])?.Matches(act)!=false)
                    break;
            }
            cx = act.SlideDown(); 
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (RepeatStatement)base._Replace(cx, so, sv);
            var no = ((QlValue?)cx.obs[search])?.Replace(cx, so, sv)?.defpos;
            if (no != (cx.done[search]?.defpos ?? search) && no is not null)
                r+=(cx,ConditionalStatement.Search, no);
            var nw = cx.Replaced(what);
            if (nw != what)
                r +=(cx, WhileStatement.What, nw);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Operand="); sb.Append(Uid(search));
            sb.Append(" What: "); sb.Append(Uid(what));
            return sb.ToString();
        }
    }
    /// <summary>
    /// An Iterate (like C continue;) statement for a stored proc/func 
    /// 
    /// </summary>
	internal class IterateStatement : Executable
	{
        /// <summary>
        /// Constructor: an iterate statement from the parser
        /// </summary>
        /// <param name="n">The name of the iterated SQL-statement</param>
		public IterateStatement(long dp,string n):base(dp,BTree<long, object>.Empty
            +(Label,n))
		{ }
        protected IterateStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static IterateStatement operator +(IterateStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (IterateStatement)et.New(m + x);
        }

        public static IterateStatement operator +(IterateStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (IterateStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new IterateStatement(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new IterateStatement(dp, m);
        }
        /// <summary>
        /// Execute the iterate statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = (LabelledActivation)cx; // from the top of the stack each time
            a.exec = this;
            return a.cont ?? cx;
		}
	}
    /// <summary>
    /// A Loop statement for a stored proc/func
    /// 
    /// </summary>
	internal class LoopStatement : Executable
	{
        /// <summary>
        /// The statements in the loop
        /// </summary>
		public CList<long> stms => (CList<long>?)mem[NestedStatement.Stms] ?? CList<long>.Empty;
        /// <summary>
        /// Constructor: a loop statement from the parser
        /// </summary>
        internal LoopStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static LoopStatement operator +(LoopStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (LoopStatement)et.New(m + x);
        }

        public static LoopStatement operator +(LoopStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == NestedStatement.Stms)
                m += (_Depth, cx._DepthLl((CList<long>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (LoopStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new LoopStatement(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new LoopStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var ns = cx.FixLl(stms);
            if (ns != stms)
                r += (NestedStatement.Stms, ns);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return Calls(stms,defpos, cx);
        }
        /// <summary>
        /// Execute the loop statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = (Activation)cx; // from the top of the stack each time
            a.exec = this;
            var act = new LabelledActivation(cx,label??"");
            var lp = new LabelledActivation(act,"");
            var na = lp;
            while(na==lp)
            {
                lp.brk = a;
                lp.cont = act;
                var sb = stms.First();
                if (cx.obs[sb?.value()??-1L] is Executable se)
                na = (LabelledActivation)se.Obey(lp);
                if (na==lp)
                    lp.signal?.Throw(a);
            }
            if (na == lp)
            {
                act.signal?.Throw(a);
                act = (LabelledActivation)lp.SlideDown();
            }
            return act.SlideDown();
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (LoopStatement)base._Replace(cx, so, sv);
            var nw = cx.ReplacedLl(stms);
            if (nw != stms)
                r += (cx, NestedStatement.Stms, nw);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            var cm = " Stms: ";
            for (var b = stms.First(); b != null; b = b.Next())
            if (b.value() is long p){
                sb.Append(cm); cm = ";";
                sb.Append(Uid(p));
            }
            return sb.ToString();
        }
    }
    internal class ForStatement : Executable
    {
        internal const long
            CountCol = -142; // long QlValue
        internal long vbl => (long)(mem[AssignmentStatement.Vbl] ?? -1L);
        internal long list => (long)(mem[QlValue.Val] ?? -1L);
        internal long col => (long)(mem[CountCol] ?? -1L);
        internal Qlx op => (Qlx)(mem[SqlValueExpr.Op] ?? Qlx.NO);
        internal long stm => (long)(mem[Procedure.Body] ?? -1L);
        internal ForStatement(long dp, QlValue f, QlValue v, Qlx o, long c, Executable x, Context cx)
            : this(dp, BTree<long, object>.Empty + (Procedure.Body,x.defpos)
                  + (_Domain,x.domain) + (CountCol,c) + (SqlValueExpr.Op,o) + (Gql,GQL.ForStatement)
                  + (AssignmentStatement.Vbl, f.defpos) + (QlValue.Val, v.defpos))
        { }
        internal ForStatement(long dp, BTree<long, object>? m = null) : base(dp, m??BTree<long,object>.Empty)
        { }
        public static ForStatement operator+(ForStatement fs,(long,object)x)
        {
            return new ForStatement(fs.defpos, fs.mem + x);
        }
        public override Context _Obey(Context cx)
        {
            var vl = (cx.val is not null && cx.val!=TNull.Value)?cx.val:cx._Ob(list)?.Eval(cx);
            var vb = cx._Ob(vbl) as QlValue ?? throw new DBException("PE10602");
            if (vl is TMultiset tm)
                for (var b = vl.First(); b != null; b = b.Next())
                    cx.binding += (vbl, b.Value());
            else if (vl is TArray ta)
                for (var i=0;i<ta.Length;i++)
                    cx.binding += (vbl, ta[i]??TNull.Value);
            else if (vl is TList tl)
                for (var i = 0; i < tl.Length; i++)
                    cx.binding += (vbl, tl[i] ?? TNull.Value);
            return cx;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(' ');sb.Append(Uid(vbl)); sb.Append(" IN "); sb.Append(Uid(list));
            if (col>0)
            { sb.Append(' '); sb.Append(op); sb.Append(' '); sb.Append(Uid(col)); }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A for statement for a stored proc/func
    /// From SQL PSM: all the conventions are different (e.g. forvn is not an ordinary QlValue)
    /// </summary>
	internal class ForSelectStatement : Executable
	{
        internal const long
            ForVn = -125, // string
            Sel = -127; // long Executable
        /// <summary>
        /// The query for the FOR
        /// </summary>
		public long sel => (long)(mem[Sel]??-1L);
        /// <summary>
        /// The identifier in the AS part
        /// </summary>
		public string? forvn => (string?)mem[ForVn];
        /// <summary>
        /// The statements in the loop
        /// </summary>
		public Executable then => (Executable)(mem[ConditionalStatement.Then]??EmptyStatement.Empty);
         internal ForSelectStatement(long dp, BTree<long, object> m) : base(dp, m+(Gql,GQL.ForStatement)) { }
        public static ForSelectStatement operator +(ForSelectStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (ForSelectStatement)et.New(m + x);
        }

        public static ForSelectStatement operator +(ForSelectStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == NestedStatement.Stms)
                m += (_Depth, cx._DepthLl((CList<long>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (ForSelectStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new ForSelectStatement(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new ForSelectStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var ns = cx.Fix(sel);
            if (ns != sel)
                r += (Sel, ns);
            var tn = (Executable)then.Fix(cx);
            if (tn != then)
                r += (ConditionalStatement.Then, tn);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return cx.obs[sel]?.Calls(defpos, cx)??false;
        }
        /// <summary>
        /// Execute a FOR statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            cx.exec = this;
            if (cx.obs[sel] is RowSet qs)
            {
                var ac = new LabelledActivation(cx, label ?? "");
                ac.Add(qs);
                for (var rb = qs.First(ac); rb != null; rb = rb.Next(ac))
                {
                    cx.cursors += (qs.defpos, rb);
                    if (cx.cursors[qs.defpos] is Cursor cu)
                        ac.values += cu.values;
                    ac.brk = cx as Activation;
                    ac.cont = ac;
                    then._Obey(ac);
                    ac.signal?.Throw(cx);
                }
                return ac.SlideDown();
            }
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (ForSelectStatement)base._Replace(cx, so, sv);
            var no = ((RowSet?)cx.obs[sel])?.Replace(cx, so, sv)?.defpos;
            if (no != (cx.done[sel]?.defpos??sel) && no is not null)
                r+=(cx, Sel, no);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (forvn != null)
            { sb.Append(" Var="); sb.Append(forvn); }
            sb.Append(" Sel="); sb.Append(Uid(sel));
            return sb.ToString();
        }
    }
    /// <summary>
    /// An Open statement for a cursor
    /// 
    /// </summary>
	internal class OpenStatement : Executable
	{
        long cursor => (long)(mem[FetchStatement.Cursor]??-1L);
        /// <summary>
        /// Constructor: an open statement from the parser
        /// </summary>
        /// <param name="n">the cursor name</param>
		public OpenStatement(long dp, SqlCursor c) : base(dp,BTree<long, object>.Empty
            +(FetchStatement.Cursor,c.defpos))
		{ }
        protected OpenStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static OpenStatement operator +(OpenStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (OpenStatement)et.New(m + x);
        }

        public static OpenStatement operator +(OpenStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (OpenStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new OpenStatement(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new OpenStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nc = cx.Fix(cursor);
            if (nc != cursor)
                r += (FetchStatement.Cursor, nc);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return ((SqlCursor?)cx.obs[cursor])?.Calls(defpos, cx)??false;
        }
        /// <summary>
        /// Execute an open statement
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (OpenStatement)base._Replace(cx, so, sv);
            var no = ((QlValue?)cx.obs[cursor])?.Replace(cx, so, sv)?.defpos;
            if (no != (cx.done[cursor]?.defpos ?? cursor) && no is not null)
                r+=(cx, FetchStatement.Cursor, no);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Cursor: "); sb.Append(cursor);
            return sb.ToString();
        }

    }
    /// <summary>
    /// A Close statement for a cursor
    /// 
    /// </summary>
	internal class CloseStatement : Executable
	{
        public long cursor => (long)(mem[FetchStatement.Cursor]??-1L);
        /// <summary>
        /// Constructor: a close statement from the parser
        /// </summary>
        /// <param name="n">The name of the cursor</param>
		public CloseStatement(long dp, SqlCursor c) : base(dp, BTree<long, object>.Empty
            + (FetchStatement.Cursor, c.defpos) + (_Domain, c.domain))
        { }
        protected CloseStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static CloseStatement operator +(CloseStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (CloseStatement)et.New(m + x);
        }

        public static CloseStatement operator +(CloseStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (CloseStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new CloseStatement(defpos, m);
        }
        internal override DBObject New(long dp,BTree<long,object>m)
        {
            return new CloseStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nc = cx.Fix(cursor);
            if (nc != cursor)
                r += (FetchStatement.Cursor, nc);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return ((SqlCursor?)cx.obs[cursor])?.Calls(defpos, cx)??false;
        }
        /// <summary>
        /// Execute the close statement
        /// </summary>
        public override Context _Obey(Context cx)
        {
            cx.Add(new EmptyRowSet(defpos,cx,Domain.Null));
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (CloseStatement)base._Replace(cx, so, sv);
            var no = ((QlValue?)cx.obs[cursor])?.Replace(cx, so, sv)?.defpos;
            if (no != (cx.done[cursor]?.defpos ?? cursor) && no is not null)
                r +=(cx, FetchStatement.Cursor, no);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Cursor: "); sb.Append(cursor);
            return sb.ToString();
        }
    }
    /// <summary>
    /// A fetch statement for a stored proc/func
    /// 
    /// </summary>
	internal class FetchStatement : Executable
	{
        internal const long
            Cursor = -129, // long SqlCursor
            How = -130, // Qlx
            Outs = -131, // CList<long> QlValue
            Where = -132; // long QlValue
        long cursor =>(long)(mem[Cursor]??-1L);
        /// <summary>
        /// The behaviour of the Fetch
        /// </summary>
        public Qlx how => (Qlx)(mem[How]??Qlx.ALL);
        /// <summary>
        /// The given absolute or relative position if specified
        /// </summary>
        public long where => (long)(mem[Where]??-1L);
        /// <summary>
        /// The tree of assignable expressions to receive values
        /// </summary>
		public CList<long> outs => (CList<long>?)mem[Outs]?? CList<long>.Empty; 
        /// <summary>
        /// Constructor: a fetch statement from the parser
        /// </summary>
        /// <param name="n">The name of the cursor</param>
        /// <param name="h">The fetch behaviour: ALL, NEXT, LAST PRIOR, ABSOLUTE, RELATIVE</param>
        /// <param name="w">The output variables</param>
        public FetchStatement(long dp, SqlCursor n, Qlx h, QlValue? w)
        : base(dp, BTree<long, object>.Empty + (Cursor, n.defpos) + (How, h) + (Where, w?.defpos??-1L))
        { }
        protected FetchStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static FetchStatement operator +(FetchStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (FetchStatement)et.New(m + x);
        }

        public static FetchStatement operator +(FetchStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == Outs)
                m += (_Depth, cx._DepthLl((CList<long>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (FetchStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new FetchStatement(defpos, m);
        }
        internal override DBObject New(long dp,BTree<long,object>m)
        {
            return new FetchStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nc = cx.Fix(cursor);
            if (nc != cursor)
                r += (Cursor, nc);
            var no = cx.FixLl(outs);
            if (outs != no)
                r += (Outs, no);
            var nw = cx.Fix(where);
            if (where != nw)
                r += (Where, nw);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return (cx.obs[cursor]?.Calls(defpos, cx)??false) || 
                (cx.obs[where]?.Calls(defpos,cx)??false) || Calls(outs,defpos,cx);
        }
        /// Execute a fetch
        /// </summary>
        /// <param name="tr">The transaction</param>
        public override Context _Obey(Context cx)
        {
            if (cx.obs[cursor] is SqlCursor cu && cx.obs[cu.spec] is RowSet cs)
            {
                // position the cursor as specified
                var rqpos = 0L;
                var rb = cx.values[cu.defpos] as Cursor;
                if (rb != null)
                    rqpos = rb._pos + 1;
                switch (how)
                {
                    case Qlx.NEXT: break; // default case
                    case Qlx.PRIOR: // reposition so we can refecth
                        rqpos -= 2;
                        break;
                    case Qlx.FIRST:
                        rqpos = 1;
                        break;
                    case Qlx.LAST:
                        {
                            int n = 0;
                            for (var e = ((RowSet?)cx.obs[cs.defpos])?.First(cx); e != null;
                                e = e.Next(cx))
                                n++;
                            rqpos = n - 1;
                            break;
                        }
                    case Qlx.ABSOLUTE:
                        rqpos = cx.obs[where]?.Eval(cx)?.ToLong()??-1L;
                        break;
                    case Qlx.RELATIVE:
                        rqpos += (cx.obs[where]?.Eval(cx)?.ToLong()??-1L);
                        break;
                }
                if (rb == null || rqpos == 0)
                    rb = ((RowSet?)cx.obs[cs.defpos])?.First(cx);
                while (rb != null && rqpos != rb._pos)
                    rb = rb.Next(cx);
                if (rb != null)
                {
                    cx.values += (cu.defpos, rb);
                    for (int i = 0; i < cs.rowType.Count; i++)
                        if (rb[i] is TypedValue c && outs[i] is long ou 
                            &&  cx.obs[ou] is QlValue sv)
                                cx.AddValue(sv, c);
 
                }
                else
                    cx = new Signal(defpos, "02000", "No obs").Obey(cx);
            }
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (FetchStatement)base._Replace(cx, so, sv);
            var nc = ((QlValue?)cx.obs[cursor])?.Replace(cx, so, sv)?.defpos;
            if (nc != (cx.done[cursor]?.defpos??cursor) && nc is not null)
                r+=(cx, Cursor, nc);
            var no = cx.ReplacedLl(outs);
            if (no != outs)
                r+=(cx, Outs, no);
            var nw = ((QlValue?)cx.obs[where])?.Replace(cx, so, sv)?.defpos;
            if (nw != (cx.done[where]?.defpos ?? where) && nw is not null)
                r+=(cx, Where, nw);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (how != Qlx.ALL)
            { sb.Append(' '); sb.Append(how); }
            if (cursor != -1)
            { sb.Append(" Cursor: "); sb.Append(Uid(cursor)); }
            var cm = " Into: ";
            for (var b = outs.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cm); cm = ",";
                    sb.Append(Uid(p));
                }
            if (where!=-1L)
            { sb.Append(" Where= "); sb.Append(Uid(where)); }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A call statement for a stored proc/func
    /// 
    /// </summary>
	internal class CallStatement : Executable
    {
        internal const long
             Call = -335;       // long SqlCall
        public long call => (long)(mem[Call] ?? -1L);
        public bool optional => (bool)(mem[Domain.Optional] ?? false);
        /// <summary>
        /// Constructor: a procedure/function call
        /// </summary>
        public CallStatement(long dp, SqlCall c, BTree<long, object>? m = null)
    : base(dp, m ?? BTree<long, object>.Empty
          + (_Domain, c.domain) + (Gql,GQL.CallQueryStatement)
          + (Call, c.defpos) + (Dependents, new CTree<long, bool>(c.defpos, true))
          + (ObInfo.Name, c.name ?? ""))
        { }
        protected CallStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        public static CallStatement operator +(CallStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (CallStatement)et.New(m + x);
        }

        public static CallStatement operator +(CallStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (CallStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new CallStatement(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new CallStatement(dp,m);
        }
        internal override CTree<long, bool> _Rdc(Context cx)
        {
            return cx.obs[call]?._Rdc(cx) ?? CTree<long, bool>.Empty;
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nc = cx.Fix(call);
            if (nc != call)
                r += (Call, nc);
            return r;
        }
        /// <summary>
        /// Execute a proc/method call
        /// </summary>
        /// <param name="tr">the transaction</param>
        public override Context _Obey(Context cx)
        {
            cx.exec = this;
            if (cx.obs[call] is not SqlCall sc)
                throw new DBException("42108");
            var proc = (Procedure)(cx._Ob(sc.procdefpos) ?? throw new DBException("42108"));
            var ac = new Context(cx, cx._Ob(proc.definer) as Role ?? throw new DBException("42108"),
                cx.user ?? throw new DBException("42108"));
            var oc = cx.values;
            var a = proc?.Exec(ac, sc.parms, sc) ?? ac;
            cx = a.SlideDown();
            cx.values = oc;
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (CallStatement)base._Replace(cx, so, sv);
            var ca = cx.ObReplace(call, so, sv);
            if (ca != call)
                r+=(cx, Call, ca);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return (cx.obs[call] is SqlCall sc) && sc.Calls(defpos, cx);
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (optional)
                sb.Append(" OPTIONAL");
            sb.Append(' '); sb.Append(name);
            sb.Append(' '); sb.Append(Uid(call));
            return sb.ToString();
        }
    }
    /// <summary>
    /// A signal statement for a stored proc/func
    /// </summary>
    internal class SignalStatement : Executable
    {
        internal const long
            Objects = -137, // BList<string>
            _Signal = -138, // string
            SetList = -139, // CTree<Qlx,long>
            SType = -140; // Qlx RAISE or RESIGNAL
        /// <summary>
        /// The signal to raise
        /// </summary>
        internal Qlx stype => (Qlx)(mem[SType] ?? Qlx.NO); // RAISE or RESIGNAL
        internal string? signal => (string?)mem[_Signal];
        internal BList<string> objects => (BList<string>?)mem[Objects]??BList<string>.Empty;
        internal CTree<Qlx, long> setlist =>
            (CTree<Qlx, long>)(mem[SetList] ?? CTree<Qlx, long>.Empty);
        /// <summary>
        /// Constructor: a signal statement from the parser
        /// </summary>
        /// <param name="n">The signal name</param>
        /// <param name="m">The signal information items</param>
		public SignalStatement(long dp, string n, params string[] obs) 
            : base(dp, _Mem(obs) +(_Signal, n))
        { }
        protected SignalStatement(long dp, BTree<long, object> m) : base(dp, m) { }
        static BTree<long,object> _Mem(string[] obs)
        {
            var r = BList<string>.Empty;
            foreach (var o in obs)
                r += o;
            return new BTree<long, object>(Objects, r);
        }
        public static SignalStatement operator +(SignalStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (SignalStatement)et.New(m + x);
        }

        public static SignalStatement operator +(SignalStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == SetList)
                m += (_Depth, cx._DepthTXV((CTree<Qlx,long>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (SignalStatement)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new SignalStatement(defpos, m);
        }
        internal override DBObject New(long dp,BTree<long,object>m)
        {
            return new SignalStatement(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var ns = cx.Fix(setlist);
            if (ns != setlist)
                r += (SetList, ns);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            for (var b = setlist.First(); b != null; b = b.Next())
                if (b.value() is long p && (cx.obs[p]?.Calls(defpos, cx)??false))
                    return true;
            return base.Calls(defpos, cx);
        }
        /// <summary>
        /// Execute a signal
        /// </summary>
        /// <param name="tr">the transaction</param>
        public override Context _Obey(Context cx)
        {
            var a = cx.GetLabelledActivation(); // from the top of the stack each time
            a.exec = this;
            if (cx.tr == null)
                return cx;
            if (stype == Qlx.RESIGNAL && !cx.tr.diagnostics.Contains(Qlx.RETURNED_SQLSTATE))
                throw new DBException("0K000").ISO();
            if (signal != null && cx.db is not null)
            {
                string? sclass = signal[0..2];
                var dia = cx.tr.diagnostics;
                dia += (Qlx.RETURNED_SQLSTATE, new TChar(signal));
                for (var s = setlist.First(); s != null; s = s.Next())
                    if (s.value() is long p && cx.obs[p] is QlValue sv)
                        dia += (s.key(), sv.Eval(cx));
                cx.db += (Transaction.Diagnostics, dia);
                Handler? h = null;
                LabelledActivation? cs;
                for (cs = a; h == null && cs != null;)
                {
                    h = cs.exceptions[signal];
                    if (h == null && char.IsDigit(signal[0]))
                        h = cs.exceptions[sclass + "000"];
                    h ??= cs.exceptions["SQLEXCEPTION"];
                    if (h == null)
                    {
                        var c = cs.next;
                        while (c != null && c is not Activation)
                            c = c.next;
                        cs = c as LabelledActivation;
                    }
                }
                if (h == null || sclass == "25" || sclass == "40" || sclass == "2D") // no handler or uncatchable transaction errors
                {
                    for (; cs != null && a != cs; a = cx.GetLabelledActivation())
                        cx = a;
                    a.signal = new Signal(defpos, signal, objects);
                }
                else
                {
                    a.signal = null;
                    cx = h._Obey(cx);
                }
            }
            return cx;
        }
        /// <summary>
        /// Throw this signal
        /// </summary>
        /// <param name="cx">the context</param>
        public void Throw(Context cx)
        {
            var e = new DBException(signal ?? "", objects);
            for (var x = setlist.First(); x != null; x = x.Next())
                if (x.value() is long p)
                    e.info += (x.key(), cx.obs[p]?.Eval(cx) ?? TNull.Value);
            throw e;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (SignalStatement)base._Replace(cx, so, sv);
            var sl = CTree<Qlx,long>.Empty;
            for (var b = setlist.First(); b != null; b = b.Next())
                if (b.value() is long p)
                    sl += (b.key(), (cx.uids[p] is long q && q!=0L)?q:b.value());
            r+=(cx, SetList, sl);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (stype != Qlx.NO)
            { sb.Append(' '); sb.Append(stype); }
            sb.Append(' '); sb.Append(signal);
            var cs = " Set: ";
            for (var b = setlist.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cs); cs = ";";
                    sb.Append(b.key()); sb.Append('=');
                    sb.Append(Uid(p));
                }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A signal for an activation
    /// </summary>
	internal class Signal
    {
        /// <summary>
        /// The signal to raise
        /// </summary>
        internal long defpos;
        internal string signal;
        internal Qlx stype = Qlx.SIGNAL;
        internal BList<string> objects = BList<string>.Empty;
        internal Exception? exception;
        internal CTree<Qlx,long> setlist = CTree<Qlx,long>.Empty;
        /// <summary>
        /// Constructor: a signal statement from the parser
        /// </summary>
        /// <param name="n">The signal name</param>
        /// <param name="m">The signal information items</param>
		public Signal(long dp, string n,params object[] obs)
        {
            defpos = dp;
            signal = n;
            foreach (var o in obs)
                if (o.ToString() is string s)
                    objects += s;
        }
        public Signal(long dp, DBException e)
        {
            defpos = dp;
            signal = e.signal;
            exception = e;
            foreach (var o in e.objects)
                if (o.ToString() is string s)
                objects += s;
        }
        /// <summary>
        /// Execute a signal
        /// </summary>
        /// <param name="tr">the transaction</param>
        public Context Obey(Context cx)
        {
            if (cx.tr == null)
                return cx;
            var a = cx.GetLabelledActivation(); // from the top of the stack each time
            if (stype == Qlx.RESIGNAL && !cx.tr.diagnostics.Contains(Qlx.RETURNED_SQLSTATE))
                throw new DBException("0K000").ISO();
            string sclass = signal[0..2];
            var dia = cx.tr.diagnostics;
            dia += (Qlx.RETURNED_SQLSTATE, new TChar(signal));
            if (exception is DBException dbex)
            {
                for (var b = dbex.info.First(); b != null; b = b.Next())
                    if (b.value() is TypedValue v)
                        dia += (b.key(), v);
                dia += (Qlx.MESSAGE_TEXT, new TChar(Resx.Format(dbex.signal, dbex.objects)));
            }
            for (var s = setlist.First(); s != null; s = s.Next())
                if (s.value() is long p)
                    dia += (s.key(), cx.obs[p]?.Eval(cx)??TNull.Value);
            if (cx.db is not null)
                cx.db += (Transaction.Diagnostics, dia);
            Handler? h = null;
            LabelledActivation? cs;
            for (cs = a; h == null && cs != null;)
            {
                h = cs.exceptions[signal];
                if (h == null && char.IsDigit(signal[0]))
                    h = cs.exceptions[sclass + "000"];
                h ??= cs.exceptions["SQLEXCEPTION"];
                if (h == null)
                {
                    var c = cs.next;
                    while (c != null && c is not Activation)
                        c = c.next;
                    cs = c as LabelledActivation;
                }
            }
            if (h == null || sclass == "25" || sclass == "40" || sclass == "2D") // no handler or uncatchable transaction errors
            {
                for (; cs != null && a != cs; a = cx.GetLabelledActivation())
                    cx = a;
                a.signal = this;
            }
            else
            {
                a.signal = null;
                cx = h._Obey(cx);
            }
            return cx;
        }
        /// <summary>
        /// Throw this signal
        /// </summary>
        /// <param name="cx">the context</param>
        public void Throw(Context cx)
        {
            if (exception is not DBException e)
            {
                e = new DBException(signal, objects);
                for (var x = setlist.First(); x != null; x = x.Next())
                    if (x.value() is long p)
                    e.info += (x.key(), cx.obs[p]?.Eval(cx)??TNull.Value);
            }
            throw e;
        }
    }
    /// <summary>
    /// A GetDiagnostics statement for a routine
    /// 
    /// </summary>
    internal class GetDiagnostics : Executable
    {
        internal const long
            List = -141; // CTree<long,Qlx> targets (each will receive a TypedValue)
        internal CTree<long, Qlx> list =>
            (CTree<long, Qlx>?)mem[List] ?? CTree<long, Qlx>.Empty;
        internal GetDiagnostics(long dp) : base(dp, BTree<long, object>.Empty) { }
        protected GetDiagnostics(long dp, BTree<long, object> m) : base(dp, m) { }
        public static GetDiagnostics operator +(GetDiagnostics et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (GetDiagnostics)et.New(m + x);
        }

        public static GetDiagnostics operator +(GetDiagnostics e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == List)
                m += (_Depth, cx._DepthTVX((CTree<long, Qlx>)o, d));
            else if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (GetDiagnostics)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new GetDiagnostics(defpos, m);
        }
        internal override DBObject New(long dp,BTree<long,object>m)
        {
            return new GetDiagnostics(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var nl = cx.Fix(list);
            if (nl != list)
                r += (List, nl);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            for (var b = list.First(); b != null; b = b.Next())
                if (cx.obs[b.key()]?.Calls(defpos, cx)??false)
                    return true;
            return base.Calls(defpos, cx);
        }
        /// <summary>
        /// _Obey a GetDiagnostics statement
        /// </summary>
        /// <param name="tr">the transaction</param>
        public override Context _Obey(Context cx)
        {
            cx.exec = this;
            for (var b = list.First(); b != null; b = b.Next())
                if (cx.obs[b.key()] is QlValue s && b.value() is Qlx t
                    && cx.tr is not null && cx.tr.diagnostics[t] is TypedValue v)
                cx.AddValue(s, v);
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (GetDiagnostics)base._Replace(cx, so, sv);
            var ls = CTree<long, Qlx>.Empty;
            for (var b = list.First(); b != null; b = b.Next())
                ls += ((cx.uids[b.key()] is long q && q!=0L) ? q: b.key(), b.value());
            r+=(cx, List, ls);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            var cm = "  ";
            for (var b = list.First(); b != null; b = b.Next())
            {
                sb.Append(cm); cm = "; ";
                sb.Append(b.value());
                sb.Append("->");
                sb.Append(Uid(b.key())); 
            }
            return sb.ToString();
        }
    }
    /// <summary>
    /// A Select statement: single row
    /// 
    /// </summary>
	internal class SelectSingle : Executable
    {
        /// <summary>
        /// The query
        /// </summary>
		public long sel => (long)(mem[ForSelectStatement.Sel] ?? -1L);
        /// <summary>
        /// The output tree
        /// </summary>
		public CList<long> outs => (CList<long>?)mem[FetchStatement.Outs] ?? CList<long>.Empty;
        /// <summary>
        /// Constructor: a select statement: single row from the parser
        /// </summary>
        /// <param name="s">The select statement</param>
        /// <param name="sv">The tree of variables to receive the values</param>
		public SelectSingle(long dp) : base(dp, BTree<long, object>.Empty)
        { }
        protected SelectSingle(long dp, BTree<long, object> m) : base(dp, m) { }
        public static SelectSingle operator +(SelectSingle et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (SelectSingle)et.New(m + x);
        }

        public static SelectSingle operator +(SelectSingle e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (p == FetchStatement.Outs)
                m += (_Depth, cx._DepthLl((CList<long>)o, d));
            else
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (SelectSingle)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new SelectSingle(defpos, m);
        }
        internal override DBObject New(long dp,BTree<long,object> m)
        {
            return new SelectSingle(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var ns = cx.Fix(sel);
            if (ns != sel)
                r += (ForSelectStatement.Sel, ns);
            var no = cx.FixLl(outs);
            if (no != outs)
                r += (FetchStatement.Outs, no);
            return r;
        }
        internal override bool Calls(long defpos, Context cx)
        {
            return Calls(outs, defpos, cx);
        }
        /// <summary>
        /// Execute a select statement: single row
        /// </summary>
        /// <param name="tr">The transaction</param>
		public override Context _Obey(Context cx)
        {
            var a = cx.GetLabelledActivation(); // from the top of the stack each time
            a.exec = this;
            if (((RowSet?)cx.obs[sel])?.First(cx) is Cursor rb)
            {
                a.AddValue(this, rb);
                for (var b = outs.First(); b != null; b = b.Next())
                    if (b.value() is long p && cx.obs[p] is QlValue sv)
                        a.AddValue(sv, rb[b.key()]);
                a.result = new TrivialRowSet(scope,a.GetUid(), a, rb);
            }
            else
                a.NoData();
            return cx;
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (SelectSingle)base._Replace(cx, so, sv);
            var no = cx.ReplacedLl(outs);
            if (no != outs)
                r+=(cx, FetchStatement.Outs, no);
            return r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Sel=");sb.Append(Uid(sel));
            var cm = " Outs: ";
            for (var b = outs.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    sb.Append(cm); cm = ",";
                    sb.Append(Uid(p));
                }
            return sb.ToString();
        }

    }
    /// <summary>
    /// The Insert keymap tree if provided is an ordered tree of some or all of the from's keymap.
    /// This will match the row type of the data rowset. 
    /// If present the data rowset needs to have its keymap reordered and expanded by nulls to
    /// match the from row set.
    /// shareable
    /// </summary>
    internal class SqlInsert : Executable
    {
        internal const long
            InsCols = -241, // Domain
            ForNode = -149, // long GqlNode
            Value = -156; // long RowSet
        internal new long source => (long)(mem[RowSet._Source] ?? -1L);
        public long value => (long)(mem[Value] ?? -1L);
        internal long forNode => (long) (mem[ForNode] ?? -1L);
        public Domain insCols => (Domain)(mem[InsCols]??Domain.Row); // tablecolumns (should be specified)
        /// <summary>
        /// Constructor: an INSERT statement from the parser.
        /// </summary>
        /// <param name="cx">The parsing context</param>
        /// <param name="fm">The rowset with target info</param>
        /// <param name="v">The uid of the data rowset</param>
        public SqlInsert(long dp, RowSet fm, long v, Domain iC, BTree<long,object>?m=null)
           : base(dp, _Mem(fm,v,iC,m))
        { }
        protected SqlInsert(long dp, BTree<long, object> m) : base(dp, m) { }
        static BTree<long, object> _Mem(RowSet fm,long v, Domain iC, BTree<long,object>?m)
        {
            var r = (m??BTree<long, object>.Empty) + (RowSet._Source, fm.defpos)
                 + (Value, v) + (Gql,GQL.InsertStatement);
            if (iC != null)
                r += (InsCols, iC);
            return r;
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new SqlInsert(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new SqlInsert(dp,m);
        }
        public static SqlInsert operator +(SqlInsert et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (SqlInsert)et.New(m + x);
        }

        public static SqlInsert operator +(SqlInsert e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (SqlInsert)e.New(m + (p, o));
        }
        internal override DBObject _Replace(Context cx, DBObject so, DBObject sv)
        {
            var r = (SqlInsert)base._Replace(cx, so, sv);
            var tg = cx.ObReplace(source, so, sv);
            if (tg != source)
                r+=(cx, RowSet._Source, tg);
            return r;
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            var tg = cx.Fix(source);
            if (tg != source)
                r = cx.Add(r, RowSet._Source, tg);
            var nv = cx.Fix(value);
            if (nv != value)
                r = cx.Add(r, Value, nv);
            return r;
        }
        public override Context _Obey(Context cx)
        {
            cx.exec = this;
            var tr = (Transaction)cx.db;
            var pos = tr.physicals.Count;
            if (cx.obs[source] is RowSet tg && cx.obs[value] is RowSet data)
            {
                var ts = BTree<long, TargetActivation>.Empty;
                for (var it = tg.rsTargets.First(); it != null; it = it.Next())
                    if (it.value() is long p && cx.obs[p] is RowSet tb)
                        ts += tb.Insert(cx, data, insCols);
                for (var ib = data.First(cx); ib != null; ib = ib.Next(cx))
                    for (var it = ts.First(); it != null; it = it.Next())
                        if (it.value() is TargetActivation ta)
                        {
                            ta.db = cx.db;
                            ta.cursors = cx.cursors;
                            ta.cursors += (ta._fm.defpos, ib);
                            cx = ta.EachRow(cx, ib._pos);
                            if (ta is TableActivation at && cx.db.objects[at.table.defpos] is Table tt)
                                cx.obs+=(tt.defpos,tt);
                            ts += (it.key(), ta);
                        }
                for (var c = ts.First(); c != null; c = c.Next())
                    if (c.value() is TargetActivation ta)
                    {
                        ta.db = cx.db;
                        cx = ta.Finish(cx);
                        ts += (c.key(), ta);
                        cx.affected ??= Rvv.Empty;
                        if (ta.affected != null)
                            cx.affected += ta.affected;
                    }
     /*           if (tg is JoinRowSet js) // combine new records in a join insert
                {
                    var rp = -1L;
                    var flds = CTree<long, TypedValue>.Empty;
                    var xt = CTree<long,bool>.Empty;
                    for (var b = js.rsTargets.First(); b != null; b = b.Next())
                        if (cx._Ob(b.key()) is Table t)
                            xt += (t.defpos, true);
                    var ps = tr.physicals;
                    for (var c = tr.physicals.PositionAt(pos); c != null; c = c.Next())
                        if (c.value() is Record r && xt.Contains(r.tabledefpos))
                        {
                            if (rp < 0)
                                rp = r.ppos;
                            flds += r.fields;
                            ps -= r.ppos;
                        }
                    tr += (Transaction.Physicals, ps + (rp,new Record4(xt, flds, 0, Level.D, rp, cx)));
                } */
            }
            return cx;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Target: ");
            sb.Append(Uid(source));
            sb.Append(" Value: "); sb.Append(Uid(value));
            if (insCols.rowType!=CTree<int, long>.Empty)
            {
                sb.Append(" Columns: [");
                var cm = "";
                for (var b = insCols.First(); b != null; b = b.Next())
                    if (b.value() is long p)
                    {
                        sb.Append(cm); cm = ",";
                        sb.Append(Uid(p));
                    }
                sb.Append(']');
            }
            if (forNode>0)
            { 
                sb.Append(" for "); sb.Append(Uid(forNode)); 
            }
            return sb.ToString();
        }
    }
    internal class DeleteNode : Executable
    {
        internal long what => (long)(mem[WhileStatement.What] ?? -1L);
        internal DeleteNode(long dp,QlValue v,bool detach)
            : base(dp,new BTree<long,object>(WhileStatement.What,v.defpos)+(Gql,GQL.RemoveStatement)) 
        { }
        protected DeleteNode(long dp,BTree<long,object>?m=null) : base(dp, m??BTree<long,object>.Empty)
        { }
        public override Context _Obey(Context cx)
        {
            // don't simply do Delete1: we need cascade behaviour
            if (cx.obs[what]?.Eval(cx) is TNode n)
            {
                var ts = new TableRowSet(cx.GetUid(), cx, n.dataType.defpos, 0L)
                    + (TableRowSet.SingleNode,n.tableRow.defpos);
                cx.Add(ts);
                var qs = new QuerySearch(cx.GetUid(), ts);
                cx.Add(qs);
                qs._Obey(cx);
            } 
            return cx;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (what>=0)
            {
                sb.Append(" node ");sb.Append(Uid(what));
            }
            return sb.ToString();
        }
    }
    /// <summary>
    /// QuerySearch is for DELETE and UPDATE 
    /// 
    /// </summary>
    internal class QuerySearch : Executable
    {
        internal const long
            Action = -146; // PIndex.ConstraintType
        internal new long source => (long)(mem[RowSet._Source] ?? -1L);
        internal PIndex.ConstraintType action => (PIndex.ConstraintType)(mem[Action] ?? PIndex.ConstraintType.NoType);
 //       internal bool detach => mem.Contains(Index.IndexConstraint);
        /// <summary>
        /// Constructor: a DELETE or UPDATE statement from the parser
        /// </summary>
        /// <param name="cx">The parsing context</param>
        internal QuerySearch(long dp, RowSet f, CTree<UpdateAssignment, bool>? ua = null)
            : base(dp, _Mem(ua) + (RowSet._Source, f.defpos))
        { }
        protected QuerySearch(long dp, BTree<long, object> m) : base(dp, m) { }
        static BTree<long,object> _Mem(CTree<UpdateAssignment, bool>? ua)
        {
            var r = new BTree<long, object>(Gql,GQL.DeleteStatement);
            if (ua is not null)
                r += (RowSet.Assig, ua);
            return r;
        }
        public static QuerySearch operator +(QuerySearch et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (QuerySearch)et.New(m + x);
        }

        public static QuerySearch operator +(QuerySearch e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (QuerySearch)e.New(m + (p, o));
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new QuerySearch(defpos, m);
        }
        internal override DBObject New(long dp, BTree<long, object>m)
        {
            return new QuerySearch(dp, m);
        }
        protected override BTree<long, object> _Fix(Context cx, BTree<long, object> m)
        {
            var r = base._Fix(cx, m);
            r += (RowSet._Source, cx.Fix(source));
            return r;
        }
        public override Context _Obey(Context cx)
        {
    //        if (detach)
    //            cx.parse |= ExecuteStatus.Detach;
            if (cx.obs[source] is RowSet tg)
            {
                var ts = BTree<long, TargetActivation>.Empty;
                for (var it = tg.rsTargets.First(); it != null; it = it.Next())
                if (it.value() is long p && cx.obs[p] is RowSet tb)
                    ts += tb.Delete(cx, tg, action);
                for (var ib = tg.First(cx); ib != null; ib = ib.Next(cx))
                    for (var it = ts.First(); it != null; it = it.Next())
                        if (it.value() is TargetActivation ta)
                        {
                            ta.db = cx.db;
                            ta.cursors = cx.cursors;
                            ta.cursors += (ta._fm.defpos, ib);
                            cx = ta.EachRow(cx, ib._pos);
                            ts += (it.key(), ta);
                        }
                for (var c = ts.First(); c != null; c = c.Next())
                    if (c.value() is TargetActivation ta)
                    {
                        ta.db = cx.db;
                        cx = ta.Finish(cx);
                        ts += (c.key(), ta);
                        cx.affected ??= Rvv.Empty;
                        if (ta.affected is not null)
                            cx.affected += ta.affected;
                    }
            }
            return cx;
        }
        /// <summary>
        /// A readable version of the delete statement
        /// </summary>
        /// <returns></returns>
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(" Target: "); sb.Append(Uid(source));
            return sb.ToString();
        }
    }
    /// <summary>
    /// Implement a searched UPDATE statement as a kind of QuerySearch
    /// (QuerySearch itself is for Delete)
    /// </summary>
    internal class UpdateSearch : QuerySearch
    {
        /// <summary>
        /// Constructor: A searched UPDATE statement from the parser
        /// </summary>
        /// <param name="cx">The context</param>
        public UpdateSearch(long dp, RowSet f)
            : base(dp, f)
        { }
        protected UpdateSearch(long dp, BTree<long, object> m) : base(dp, m) { }
        public static UpdateSearch operator +(UpdateSearch et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (UpdateSearch)et.New(m + x);
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new UpdateSearch(defpos, m);
        }
        public override Context _Obey(Context cx)
        {
            cx.result = null;
            if ((cx.result??cx.obs[source]) is RowSet tg)
            {
                var ts = BTree<long, TargetActivation>.Empty;
                for (var it = tg.rsTargets.First(); it != null; it = it.Next())
                    if (it.value() is long p && cx.obs[p] is RowSet tb)
                        ts += tb.Update(cx, tg, action);
                for (var ib = tg.First(cx); ib != null; ib = ib.Next(cx))
                    for (var it = ts.First(); it != null; 
                        it = it.Next())
                        if (it.value() is TargetActivation ta)
                        {
                            ta.db = cx.db;
                            ta.cursors = cx.cursors;
                            ta.cursors += (ta._fm.defpos, ib);
                            ta.values += ib.values;
                            cx = ta.EachRow(cx, ib._pos);
                            cx.db = ta.db;
                            ts += (it.key(), ta);
                        }
                for (var c = ts.First(); c != null; c = c.Next())
                    if (c.value() is TargetActivation ta)
                    {
                        ta.db = cx.db;
                        cx = ta.Finish(cx);
                        ts += (c.key(), ta);
                        cx.affected ??= Rvv.Empty;
                        if (ta.affected != null)
                            cx.affected += ta.affected;
                    }
            }
            return cx;
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new UpdateSearch(dp, m);
        }
    }
    internal class SchemaStatement : Executable
    {
        internal ExplicitRowSet ers;
        internal QlValue q1;
        internal QlValue q2;
        internal long pos = 0;
        internal bool expects = false;
        internal SchemaStatement(long dp, Context cx, BTree<long, object>? m = null)
            : base(dp, m)
        {
            var n = new Ident("NAME", cx.GetUid());
            var v = new Ident("JSON", cx.GetUid());
            q1 = (QlValue)cx.Add(new QlValue(n, new BList<Ident>(n), cx, Domain.Char));
            q2 = (QlValue)cx.Add(new QlValue(v, new BList<Ident>(v), cx, Domain.Char));
            var d = new Domain(Qlx.TABLE, cx, new BList<DBObject>(q1)+ q2);
            ers = (ExplicitRowSet)cx.Add(new ExplicitRowSet(0L,cx.GetUid(),cx,d,BList<(long,TRow)>.Empty));
        }
        TRow _Row(Table tb,Context cx)
        {
            var sb = new StringBuilder();
            tb.SchemaJson(cx, sb);
            return new TRow(ers, new TChar(tb.NameFor(cx)), new TChar(sb.ToString()));
        }
        public override Context _Obey(Context cx)
        {
            var tb = cx._Ob(ers.target) as Table;
            if (tb is not null)
                ers += (ExplicitRowSet.ExplRows, ers.explRows + (pos++, _Row(tb, cx)));
            else if (mem[MatchStatement.MatchList] is BList<GqlNode> ns)
            {
                var done = CTree<Domain, bool>.Empty;
                for (var b = ns.First(); b != null; b = b.Next())
                    if (b.value().domain is Table nt && !done.Contains(nt))
                    {
                        done += (nt, true);
                        ers += (ExplicitRowSet.ExplRows, ers.explRows + (pos++, _Row(nt, cx)));
                    }
            }
            else if (expects)
            {
                var sb = new StringBuilder('{');
                var cc = "\r\n";
                if (cx.graphType is TGraphType gt)
                    for(var b=gt.scenarii.First();b!=null;b=b.Next())
                        if (b.value() is TExpectation e)
                        {
                            sb.Append(cc); cc = ",\r\n";
                            sb.Append(b.value().ToString(cx));
                        }
                sb.Append('}');
                ers += (ExplicitRowSet.ExplRows, ers.explRows + (pos++,
                    new TRow(ers, new TChar(cx.db.name), new TChar(sb.ToString()))));
            }
            else
            {
                var sb = new StringBuilder('{');
    //            var cc = "\r\n";
    //            var es = cx.graphType?.elementTypes??CTree<string,Domain>.Empty;
                if (cx.graphType is TGraphType gt)
                    sb.Append(gt.ToString(cx));
                /*               else
                                   for (var b = cx.db.types.First(); b != null; b = b.Next())
                                       if (cx.db.objects[b.value()] is Table t)
                                           es += (t.defpos, true);
                               for (var c = es.First(); c != null; c = c.Next())
                               {
                                   if (cx.db.objects[c.key()] is not DBObject ob) continue;
                                   if (ob is GraphType tg)
                                   {
                                       sb.Append(cc); cc = ",\r\n";
                                       sb.Append("GraphType: { ");
                                       sb.Append("Iri : "); sb.Append(tg.iri);
                                       var st = new StringBuilder();
                                       var cs = "";
                                       var cm = "\r\n\tTables: {\r\n";
                                       for (var b = cx.role.dbobjects.First(); b != null; b = b.Next())
                                           if (cx.db.objects[b.value()] is Table t && t is not NodeType && t.defpos > 0)
                                           {
                                               st.Append(cm); cm = ",\r\n";
                                               t.SchemaJson(cx, st, 2);
                                           }
                                       if (st.Length > 0)
                                       { st.Append('}'); sb.Append(cs); cs = ","; sb.Append(st); }
                                       var sn = new StringBuilder();
                                       cm = "\r\n\tNodes: {\r\n";
                                       for (var b = cx.role.nodeTypes.First(); b != null; b = b.Next())
                                           if (cx.db.objects[b.value()] is NodeType t && t is not EdgeType && t.defpos > 0)
                                           {
                                               sn.Append(cm); cm = ",\r\n";
                                               t.SchemaJson(cx, sn, 2);
                                           }
                                       if (sn.Length > 0)
                                       { sn.Append('}'); sb.Append(cs); cs = ","; sb.Append(sn); }
                                       var se = new StringBuilder();
                                       cm = "\r\n\tEdges: {\r\n";
                                       for (var b = cx.role.edgeTypes.First(); b != null; b = b.Next())
                                           if (cx.db.objects[b.value()] is EdgeType t && t.defpos > 0)
                                           {
                                               se.Append(cm); cm = ",\r\n";
                                               t.SchemaJson(cx, se, 2);
                                           }
                                       if (se.Length > 0)
                                       { se.Append('}'); sb.Append(cs); sb.Append(se); }
                                       sb.Append('}');
                                   }
                               } */
                if (cx.graph is TGraph g)
                    sb.Append(g.ToString(cx));
     /*         {
      *         sb.Append(cc); cc = ",\r\n";
                    sb.Append("Graph: { ");
                    sb.Append("Name: "); sb.Append(name);
                    sb.Append(" Nodes: ");
                    var cm = '[';
                    for (var b = g.nodes.First(); b != null; b = b.Next())
                    {
                        sb.Append(cm); cm = ','; sb.Append(b.key().defpos);
                    }
                    sb.Append(']');
                }
     */
                sb.Append("}\r\n");
                ers += (ExplicitRowSet.ExplRows, ers.explRows + (pos++,
                        new TRow(ers, new TChar(cx.db.name), new TChar(sb.ToString()))));
            }
            cx.result = ers;
            return cx;
        }
    }
    internal class BuildGraph : Executable
    {
        public BuildGraph(Context cx, string cr, MatchStatement? ms = null) : base(cx, cr)
        {
        }
        internal BuildGraph(long dp, BTree<long, object>? m = null) : base(dp, m)
        {
        }
    }
    internal class GraphInsertStatement : Executable
    {
        internal const long
            AtSchemaLevel = -333, // bool
            GraphExps = -307; // BList<ObTree> GqlNode (alternately with GqlEdges)
        // In MatchStatement we can also have SqlNodes that are SqlPaths 
        internal BList<ObTree> graphExps =>
            (BList<ObTree>)(mem[GraphExps] ?? BList<ObTree>.Empty);
        internal Executable stm => 
            (Executable)(mem[ConditionalStatement.Then] ?? EmptyStatement.Empty);
        internal bool atSchemaLevel => (bool)(mem[AtSchemaLevel] ?? false);
        public GraphInsertStatement(long dp, bool sch, BList<ObTree> ge, Executable th)
            : base(dp, new BTree<long, object>(GraphExps, ge) + (ConditionalStatement.Then, th) +(AtSchemaLevel,sch)
                  + (Gql,GQL.InsertGraphPattern))
        { }
        public GraphInsertStatement(long dp, BTree<long, object>? m = null) : base(dp, m??BTree<long,object>.Empty)
        { }

        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new GraphInsertStatement(dp,m);
        }
        /// <summary>
        /// GraphInsertStatement contains a CTree of GqlNode in lexical sequence.
        /// Some of these GqlNodes may be GqlReferences 
        ///     - referring to existing nodes (from a previous Match), or
        ///     - referring to a node being built by this transaction (maybe from a previous Insert)
        /// GqlNodes with a docValue or labels are always new.
        ///     Later references to them may add connectors
        /// It is possible that the GraphInsertStatement might add a connection to an existing node
        /// In _Obey() we construct docValues for all the nodes including reference value information.
        /// </summary>
        /// <param name="cx">the context</param>
        /// <returns>the same context</returns>
        /// <exception cref="DBException"></exception>
        public override Context _Obey(Context cx)
        {
            var ne = CTree<long, GqlNode>.Empty;  // Nodes to build
            if (cx.next is Context px)
                cx.names += px.names;
            var ib = (cx.result as RowSet)?.First(cx); // if we have an incoming rowset, obey for each row
            do
            {
                if (ib != null)
                {
                    cx.values += ib.values;
                    cx.binding += ib.values;
                }
                for (var b = graphExps.First(); b != null; b = b.Next())
                    if (b.value() is ObTree ge)
                    {
                        GqlNode? gb = null; // previous GqlNode
                        GqlNode? gu = null; // what gb refers to
                        TypedValue? nb = null;   // value of previous GqlNode 
                        // make a stack of afters for handling set connectors
                        var afs = BTree<long,ABookmark<GqlNode, Qlx>>.Empty;
                        ABookmark<GqlNode, Qlx>? af = null;
                        long at = 0;
                        for (var bb = ge.First(); bb != null; bb = bb.Next())
                            if (bb.value() is GqlNode gc)
                                if (gc is GqlSet)
                                {
                                    gb = gc;
                                    nb = gc.Eval(cx);
                                }
                                else // current GqlNode
                                {
                                    GqlNode gt = gc.Target(cx);
                                    TypedValue? nc = gt.Eval(cx);
                                    var vs = (nc as TNode)?.tableRow.vals ?? CTree<long, TypedValue>.Empty;
                                    var preconDone = false;
                                    if (gt.preCon is TConnector cr && nb is TNode n1 && nc is TNode c1 && cr.rd is not null)
                                        if (n1.defpos < Transaction.TransPos)
                                        {
                                            vs += (cr.cp, new TRef(n1.defpos, Table.FindOrCreateRefDomain(cx, cr.rd)));
                                            cx.Add(new Update(c1.defpos, c1.tableRow.tabledefpos, vs, cx.db.nextPos, cx));
                                            preconDone = true;
                                        }
                                    Table et = gt._Type(cx, gc.domain, gc.defpos);
                                    var ls = gt.docValue;
                                    if (gt.preCon is TConnector rc)
                                    {
                                        if (nb is TSet ts && rc.q==Qlx.ARROWL
                                            && cx.db.objects[rc.cp] is TableColumn sc)
                                        {
                                            var s = sc.NameFor(cx);
                                            if (s == null || s == "")
                                                s = rc.cn;
                                            ls = DocAdd(cx, ls - s, sc, s, ts);
                                        }
                                        else if (nb is TNode n2
                                             && !preconDone) // maybe this code can be removed?
                                        {
                                            var rf = new TRef(n2.defpos, Table.FindOrCreateRefDomain(cx, nb.dataType));
                                            if (cx.db.objects[rc.cp] is TableColumn tc)
                                            {
                                                var s = tc.NameFor(cx);
                                                if (s == null || s == "")
                                                    s = rc.cn;
                                                ls = DocAdd(cx, ls - s, tc, s, rf);
                                            }
                                            else if (nc is TNode c2)
                                                (_, ls) = et.Connect(cx, n2, c2, gt.preCon, ls);
                                        }
                                    }
                                    else if (gt.before != null && nb is TNode n3 && gt.domain.infos[cx.role.defpos] is ObInfo oi)
                                    {
                                        var rf = new TRef(n3.defpos, Table.FindOrCreateRefDomain(cx, nb.dataType));
                                        for (var mb = oi.model.First(); mb != null; mb = mb.Next())
                                            for (var lb = mb.value().First(); lb != null; lb = lb.Next())
                                                if (cx.db.objects[lb.value()] is TableColumn tc)
                                                {
                                                    if (tc.domain.kind == Qlx.REF && tc.domain.elType is Domain lt
                                                    && nb.dataType.EqualOrStrongSubtypeOf(lt))
                                                    {
                                                        ls -= lt.name;
                                                        ls = DocAdd(cx, ls, tc, tc.NameFor(cx), rf);
                                                    }
                                                    else if (tc.domain.kind == Qlx.SET && tc.domain.elType?.elType is Domain le
                                                        && nb.dataType.EqualOrStrongSubtypeOf(le))
                                                    {
                                                        ls -= le.name;
                                                        ls = DocAdd(cx, ls, tc, tc.NameFor(cx), new TRefSet(tc.domain) + rf);
                                                    }
                                                }
                                        if (oi.model == CTree<string, CTree<Qlx, long>>.Empty)
                                            for (var e = gt.before.First(); e != null; e = e.Next())
                                                if (cx.values[e.key().defpos] is TNode en)
                                                    for (var f = gt.domain.colRefs[e.key().domain.defpos]?.First();
                                                        f != null; f = f.Next())
                                                        if (cx.db.objects[f.key()] is TableColumn tc)
                                                        {
                                                            if (tc.domain.kind == Qlx.REF
                                                                && tc.domain.elType is Table td && td.NameFor(cx) is string nd)
                                                            {
                                                                ls -= nd;
                                                                ls = DocAdd(cx, ls, tc, tc.NameFor(cx), rf);
                                                            }
                                                            else if (tc.domain.kind == Qlx.SET
                                                                && tc.domain.elType?.elType is Table te
                                                                && te.NameFor(cx) is string nn
                                                                && nb.dataType.EqualOrStrongSubtypeOf(te))
                                                            {
                                                                ls -= nn;
                                                                ls = DocAdd(cx, ls, tc, tc.NameFor(cx),
                                                                    new TSet(tc.domain) + new CTree<TypedValue, bool>(rf, true));
                                                            }
                                                        }
                                    }
                                    et = (Table)(cx.db.objects[et.defpos] ?? et);
                                    gt += (_Domain, et);
                                    gt += (Scope, defpos);
                                    gt += (GqlNode.DocValue, ls);
                                    cx.obs += (gt.defpos, gt);
                                    if (nc is TTypeSpec)
                                    {
                                        gt.Create(cx, et, gc.scope, ls);
                                        nc = cx.values[gt.defpos] as TNode;
                                    }
                                    /* This section is confusing because nb and nc can both be sets of nodes
                                     */
                                    if (gb?.postCon is TConnector rp) // maybe this code can be removed?
                                    {
                                        if (cx.db.objects[rp.cp] is TableColumn tc)
                                        {
                                            var s = tc.NameFor(cx);
                                            if (s == null || s == "")
                                                s = rp.cn;
                                            var lr = gb.docValue;
                                            if (nc is TNode c6 && Table.Connect(cx, c6, rp, rp) is TypedValue v && v != TNull.Value)
                                            {
                                                lr = DocAdd(cx, lr, tc, s, v);
                                                gb += (GqlNode.DocValue, lr);
                                                cx.obs += (gb.defpos, gb);
                                            }
                                        }
                                    }
                                    if (nc is TNode c5)
                                    {
                                        for (var e = gt.domain.colRefs.First(); e != null; e = e.Next())
                                            for (var f = e.value().First(); f != null; f = f.Next())
                                                if (nc is TNode c3 && 
                                                    (c3.tableRow.vals[f.key()] ?? TNull.Value) == TNull.Value)
                                                    cx.checkEdges += (c3.defpos, c3.tableRow);
                                        if (gb != null && gb.postCon is TConnector oc
                                            && cx.db.objects[oc.cp] is TableColumn co)
                                        {
                                            if (oc.rd is not null && nb is TNode n4 && gu != null)
                                            {// we are adding a reference to nc to an existing node nb
                                                var ns = n4.tableRow.vals;
                                                var tb = (Table)gb.domain;
                                                if (nc is TNode c4)
                                                {
                                                    var dn = c4.dataType.EqualOrStrongSubtypeOf(oc.rd)?
                                                        Table.FindOrCreateRefDomain(cx,oc.rd) 
                                                        :Table.FindOrCreateRefDomain(cx, c4.dataType);
                                                    var rf = new TRef(c4.defpos, dn);
                                                    if (co.domain.kind == Qlx.REF)
                                                        ns += (oc.cp, rf);
                                                    else if (co.domain.kind == Qlx.SET && co.domain.elType is Domain se)
                                                    {
                                                        if (((Transaction)cx.db).physicals[n4.defpos] is Record r
                                                            && r.fields[oc.cp] is TSet os)
                                                            ns += (oc.cp, os + rf);
                                                        else
                                                        {
                                                            var ss = Domain.FindOrCreateDomain(cx,new Domain(-1L,Qlx.SET,se));
                                                            ns += (oc.cp, new TRefSet(ss) + rf);
                                                        }
                                                    }
                                                    ns = FillReferenceKey(cx, co, ns);
                                                }
                                                else
                                                    ns += (oc.cp, nc);
                                                var tr = cx.db as Transaction ?? throw new PEException("PE03061");
                                                var done = false;
                                                for (var bp = cx.checkEdges.First(); bp != null && !done; bp = bp.Next())
                                                    if (tr.physicals[bp.key()] is Record rr && rr.node == gu.defpos)
                                                    {
                                                        rr.fields += ns;
                                                        tb = (Table)(rr.Install(cx) ?? throw new PEException("PE73023"));
                                                        cx.checkEdges += (rr.defpos, new TableRow(rr.tabledefpos, rr.fields));
                                                        done = true;
                                                    }
                                                if (!done)
                                                {
                                                    if (n4.defpos >= Transaction.TransPos // we fix without update
                                                        && ((Transaction)cx.db).physicals[n4.defpos] is Record r)
                                                    {
                                                        r.fields += ns;
                                                        cx.Add(r);
                                                    }
                                                    else
                                                    {
                                                        var u = new Update(n4.defpos, gb.domain.defpos, ns, cx.db.nextPos, cx);
                                                        cx.Add(u);
                                                    }
                                                }
                                                if (tb.tableRows[n4.defpos] is TableRow nr)
                                                    cx.binding += (gb.defpos, new TNode(cx, nr));
                                            }
                                        }
                                        else if (gb?.after != null && nb is TNode n5 && nc!=null
                                            && gb.domain.infos[cx.role.defpos] is ObInfo oi
                                            && cx.db is Transaction tr
                                            && tr.physicals[n5.defpos] is Record r)
                                        {
                                            var ch = false;
                                            for (var mb = oi.model.First(); mb != null; mb = mb.Next())
                                                for (var lb = mb.value().First(); lb != null; lb = lb.Next())
                                                    if (cx.db.objects[lb.value()] is TableColumn tc
                                                        && tc.domain.elType is Domain lt
                                                    && (nc.dataType.EqualOrStrongSubtypeOf(lt)
                                                       || nc.dataType.EqualOrStrongSubtypeOf(lt.elType))
                                                    && gb.docValue[tc.NameFor(cx)]?.Eval(cx) is TypedValue v)
                                                    {
                                                        r.fields += (tc.defpos, v);
                                                        ch = true;
                                                    }
                                            for (var d = gb.domain.colRefs.First(); d != null; d = d.Next())
                                                for (var c = d.value().First(); c != null; c = c.Next())
                                                    if (cx.db.objects[c.key()] is TableColumn cp
                                                        && cx.db.objects[d.key()] is Table dt
                                                        && gb.docValue[cp.NameFor(cx)]?.Eval(cx) is TypedValue v
                                                        && v != TNull.Value)
                                                    {
                                                        r.fields += (cp.defpos, v);
                                                        ch = true;
                                                    }
                                            if (ch)
                                                cx.db = tr + (n5.defpos, r);
                                        }
                                    }
                                    if (af != null)
                                    {
                                        if ((af = af.Next()) == null)
                                            at--;
                                        else
                                            afs += (at, af);
                                    }
                                    if (af == null)
                                    {
                                        gb = gc;
                                        nb = nc;
                                    }
                                    if (gc.after?.First() is ABookmark<GqlNode, Qlx> gf)
                                    {
                                        afs += (at++, gf);
                                        af = gf;
                                    }
                                    gu = gt;
                                    if (atSchemaLevel)
                                        gc?.InsertSchema(cx);
                                }
                        for (var g = ne.First(); g != null; g = g.Next())
                            if (g.value() is GqlNode gc
                                && gc.domain is Table et)
                                gc.Create(cx, et, gc.scope, gc.docValue);
                        ne = CTree<long, GqlNode>.Empty;
                    }
            }
            while ((ib = ib?.Next(cx)) != null);
            return cx;

        }
        //
        private CTree<long,TypedValue> FillReferenceKey(Context cx, TableColumn tc, CTree<long, TypedValue> ns)
        {
            if (tc.keyMap == CTree<int, long>.Empty)
                return ns;
            if (tc.domain.kind==Qlx.REF && cx.db.objects[tc.domain.elType?.defpos ?? -1L] is Table rt
                && rt.FindPrimaryIndex(cx) is Index px
                && ns[tc.defpos]?.ToLong() is long rp
                && rt.tableRows[rp] is TableRow tr)
            {
                var d = tc.keyMap.First();
                for (var c = px.keys.First(); d != null && c != null; c = c.Next(), d = d.Next())
                    if (cx.db.objects[d.value()] is TableColumn kc)
                        ns += (kc.defpos, tr.vals[c.value()] ?? TNull.Value);
            }
            if (tc.domain.kind == Qlx.SET && cx.db.objects[tc.domain.elType?.elType?.defpos ?? -1L] is Table st
                && st.FindPrimaryIndex(cx) is Index ps
                && ns[tc.defpos] is TSet rs)
            {
                var kc = cx.db.objects[tc.keyMap.First()?.value()??-1L] as TableColumn??throw new PEException("PE67013");
                var k = ns[kc.defpos] as TSet ?? new TSet(kc.domain);
                for (var e = rs.First(); e != null; e = e.Next())
                    if (e.Value()?.ToLong() is long p && st.tableRows[p] is TableRow sr)
                        for (var c = ps.keys.First(); c != null; c = c.Next())
                            k += sr.vals[c.value()]??TNull.Value;
                ns += (kc.defpos, k);
            }
            return ns;
        }

        internal static CTree<string,QlValue> DocAdd(Context cx,CTree<string,QlValue> ls,TableColumn tc, string s, TypedValue v)
        {
            if (!ls.Contains(s) && v is TRef rf && rf.dataType.elType?.EqualOrStrongSubtypeOf(tc.domain.elType??Domain.TypeSpec)==true)
                return ls + (s, new SqlLiteral(cx.GetUid(), v));
            if (v is TSet ts && tc.domain.elType?.EqualOrStrongSubtypeOf(tc.domain.elType ?? Domain.TypeSpec) == true)
            {
                var lv = ls[s]?.Eval(cx);
                var le = (lv==null||lv==TNull.Value)?new TSet(ts.dataType):lv;
                return ls + (s, new SqlLiteral(cx.GetUid(), le + v));
            }
            return ls;
        }
        internal CTree<string,long> GraphTypes(Context cx)
        {
            var r = CTree<string, long>.Empty;
            for (var b = graphExps.First(); b != null; b = b.Next())
                if (b.value() is ObTree nl)
                    for (var c = nl.First(); c != null; c = c.Next())
                        if (c.value() is GqlNode sn)
                            r += (sn.domain.NameFor(cx), sn.domain.defpos);
            return r;
        }
/*        /// <summary>
        /// There are two situations where the one-at-a-time strategy of GQL INSERT statements
        /// is at variance with the requirement for transaction management:
        /// (a) where a new node has a label set with more than one label
        /// (b) where a new edge is not binary.
        /// These situations are managed by cx.newNodes.
        /// In both cases we intervene at the end of GraphInsertStatement._Obey,
        /// to construct a compound record R' for the new node (resp. new edge) N.
        /// Then we restore the database to the first record for N, and install R'.
        /// Intervening physicals if any get re-installed in this process.
        /// </summary>
        /// <param name="cx"></param>
        /// <param name="nd"></param>
        /// <param name="ps"></param>
        internal Database JoinRecords(Context cx,long nd,CTree<long,bool> ps)
        {
            var tbs = CTree<long, bool>.Empty;
            var fl = CTree<long, TypedValue>.Empty;
            var tr = (Transaction)cx.db;
            var tph = tr.physicals;
            var tb = -1L;
            var rp = -1L;
            var st = -1L;
            var lv = Level.D;
    //        var nodeOrEdge = false;
            Record? backto = null;
            if (cx.obs[nd] is GqlNode g)
            {
                for (var b = ps.First(); b != null; b = b.Next())
                {
                    if (tr.physicals[b.key()] is Record r)
                    {
                        if (backto == null)
                            backto = r;
                        st = r.subType;
                        lv = r.classification;
                        tbs += (r.tabledefpos, true);
                        cx.obs -= r.tabledefpos;
                    //    nodeOrEdge = r.nodeOrEdge;
                        for (var c = r.fields.First(); c != null; c = c.Next())
                        {
                            var o = fl[c.key()] ?? TNull.Value;
                            var n = r.fields[c.key()] ?? TNull.Value;
                            if (n != TNull.Value)
                            {
                                if (o is TSet ts)
                                {
                                    if (n is TSet ns)
                                        fl += (c.key(), ts + ns);
                                    else
                                        fl += (c.key(), ts + n);
                                }
                                else if (o is TList tl)
                                {
                                    if (n is TList nl)
                                        fl += (c.key(), tl + nl);
                                    else
                                        fl += (c.key(), tl + n);
                                }
                                fl += (c.key(), n);
                            }
                        }
                        if (rp < 0)
                        {
                            rp = b.key();
                            tb = r.tabledefpos;
                        }
                        if (g is GqlEdge)
                            cx.checkEdges -= b.key();
                        tph -= b.key();
                    }
                }
                if (backto != null)
                    cx.BackTo(backto);
                var r4 = new Record4(tbs, fl, st, lv, rp, cx);
                tph += (rp, r4);
                cx.db = ((Transaction)cx.db) + (Transaction.Physicals, tph);
                cx.Add(r4);
                cx.obs += (nd, g);
                // now replay the affected part of the transaction
                if (backto != null)
                    for (var b = tph.PositionAt(backto.ppos); b != null; b = b.Next())
                    {
                        var ph = b.value();
                        ph.db = cx.db;
                        cx.Add(ph);
                    }
            }
            return cx.db;
        } */
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (atSchemaLevel)
                sb.Append(" SCHEMA");
            sb.Append('['); sb.Append(graphExps);sb.Append(']');
            if (stm != EmptyStatement.Empty)
            { sb.Append(" THEN "); sb.Append(stm); }
            return sb.ToString();
        }
    }
    /// <summary>
    /// The lhs of each assignment should be an unbound identifier
    /// </summary>
    /// <param name="dp"></param>
    /// <param name="m"></param>
    class LetStatement(long dp, BTree<long, object> m) : Executable(dp, m)
    {
        internal CTree<UpdateAssignment, bool> assig =>
            (CTree<UpdateAssignment, bool>)(mem[RowSet.Assig] ?? CTree<UpdateAssignment, bool>.Empty);
        public static LetStatement operator+(LetStatement ls,(long,object)x)
        {
            return new LetStatement(ls.defpos, ls.mem + x);
        }
        public override Context _Obey(Context cx)
        {
            var vs = CTree<long, TypedValue>.Empty;
            var ls = BList<DBObject>.Empty;
            for (var c = assig.First(); c != null; c = c.Next())
            {
                var ua = c.key();
                if (cx.obs[ua.val] is QlValue sv)
                {
                    ls += sv;
                    vs += (ua.vbl, sv.Eval(cx));
                }
                cx.binding += vs;
            }
            var dm = new Domain(Qlx.TABLE, cx, ls);
            cx.result = BindingRowSet.Get(cx, new TRow(dm, vs));
            return cx;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(domain);
            var cm = "[";
            for (var b=assig.First();b!=null;b=b.Next())
            {
                sb.Append(cm);cm = ",";
                sb.Append(Uid(b.key().vbl));sb.Append('=');
                sb.Append(Uid(b.key().val));
            }
            sb.Append(']');
            return sb.ToString();
        }
    }
    class OrderAndPageStatement(long dp, BTree<long, object> m) : QueryStatement(dp, m)
    {
        public Domain rowOrder => (Domain)(mem[RowSet.RowOrder] ?? Domain.Null);
        public int offset => (int)(mem[RowSetSection.Offset] ?? 0);
        public int size => (int)(mem[RowSetSection.Size] ?? 0);
        public static OrderAndPageStatement operator +(OrderAndPageStatement ls, (long, object) x)
        {
            return new OrderAndPageStatement(ls.defpos, ls.mem + x);
        }
        public override Context _Obey(Context cx)
        {
            if (cx.result is not RowSet sr)
               return cx; //throw new DBException("02000");
            if (sr.Built(cx) && sr.rows?.Length<=offset+size && rowOrder==Domain.Null)
            {
                cx.result = sr;
                return cx;
            }
            var nr = BList<(long, TRow)>.Empty;
            var od = (mem[RowSet.RowOrder] as Domain) ?? Domain.Row;
            var rs = (od.Length==0)?sr:sr.Sort(cx, od, false);
            var ff = (int)(mem[RowSetSection.Offset] ?? 0);
            var lm = (int)(mem[RowSetSection.Size] ?? 0);
            if (ff != 0 || lm != 0)
                rs = new RowSetSection(cx, rs, ff, lm);
            for (var b = rs.First(cx); b != null; b = b.Next(cx))
                nr += (b._pos, b);
            var nb = new ExplicitRowSet(sr.scope,cx.GetUid(), cx, sr, nr);
            cx.Add(nb);
            cx.result = nb;
            return cx;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            if (rowOrder!=Domain.Null)
            {
                sb.Append(" Order ");sb.Append(Uid(rowOrder.defpos));
            }
            if (offset!=0)
            { 
                sb.Append(" Offset "); sb.Append(offset);
            }
            if (size!=0)
            {
                sb.Append(" Size "); sb.Append(size);
            }
            return sb.ToString();
        }
    }
    class FilterStatement(long dp, BTree<long, object> m) : Executable(dp, m)
    {
        public static FilterStatement operator +(FilterStatement ls, (long, object) x)
        {
            return new FilterStatement(ls.defpos, ls.mem + x);
        }
        public override Context _Obey(Context cx)
        {
            var ap = (long)(mem[Scope] ?? 0L);
            var bt = cx.result
                ?? new ExplicitRowSet(ap,cx.GetUid(), cx, Domain.Row, new BList<(long, TRow)>((cx.GetUid(), TRow.Empty)));
            var nr = BList<(long, TRow)>.Empty;
            if (mem[RowSet._Where] is CTree<long, bool> wh)
            {
                bt += (RowSet._Where, wh);
                bt = (Domain)cx.Add(bt);
            }
            if (bt is RowSet br)
                for (var b = br.First(cx); b != null; b = b.Next(cx))
                {
                    if (b.Matches(cx))
                        nr += (b._pos, b);
                }
            else if (bt is BindingRowSet bu)
                for (var b = bu.First(cx); b != null; b = b.Next(cx) as BindingRowSet.Bindings)
                    if (b.Matches(cx))
                        nr += (b._pos, b);
            var nb = new ExplicitRowSet(ap,bt.defpos, cx, bt, nr);
            cx.Add(nb);
            cx.result = nb;
            return cx;
        }
    }
    /// <summary>
    /// The Match syntax consists of a graph expression, an optional where condition and an optional action part.
    /// Parsing of the graph expression results in a collection of previously unbound identifiers(GDefs) 
    /// and a collection of constraints(boolean SqlValueExpr). By default, the resulting domain is an ExplicitRowSet
    /// whose keymap match the bindings CList<TGParam>(an ordering of GDefs). Whether or not it is the final valueType,
    /// this bindingtable is used during the match process to eleminate duplicate rows in the valueType.
    /// If a return (or Yield) statement is present, a rowset built from its rows becomes the Match valueType: 
    /// a SelectRowSet, built directly by the MatchStatement. Such a RETURN statement is just one 
    /// of the statement types that can be dependent on the Match: it is very common for the dependent statement 
    /// to be CREATE. Any dependent statement(s) are executed by AddRow in the EndStep of the match process, 
    /// using the binding values it has found.
    /// Like the CREATE syntax, a graph expression consists of a tree of node-edge-node chains. A path pattern 
    /// also has this form but has the effect of an edge, since the starting and ending nodes are merged with the
    /// adjacent nodes of the enclosing expression. If either part of this structural description is missing
    /// in the given match expression, blank nodes are inserted so that the MatchStatement obeys these rules.
    /// The graph expression cannot contain subtype references or SqlExpressions and the match process
    /// does not construct any nodes: all identifiers are either unbound or constant identfiers 
    /// or values that are used for matching subgraphs.
    /// During the steps of the evaluation, unbound identiers are progressively bound to particular values, and their
    /// binding values become additional constraints. 
    /// Evaluation of the match statement traverses all of the nodes/edges in the database: each full traversal
    /// building a row of the bindingtable. The set of nodes and edges matched in that row is a graph
    /// and in this way a match statement defines a graph (the result of the graphs of its rows).
    /// If there is a dependent statement, it is obeyed for each row of the binding table.
    /// During pattern matching, the pattern is traversed: (a) on a node expression the database is examined for nodes
    /// that match it, and where it satisfies all constraints on that node, the bindings are noted.
    /// (b) For each matching node, if the next match expression is an edge, the database is examined for suitable edges, and so on.
    /// In this way the process has (a) ExpSteps and (b) NodeSteps: there are also 
    /// (c) PathSteps for the start of the next repetition of a path pattern, 
    /// (d) GraphSteps for the next graph pattern in the MatchStatement, and
    /// (e) an EndStep to record the resulting row in the bindingtable, and execute the dependent statement.
    /// Each step apart from the end step has a next step, which is obeyed on success.
    /// On completion of the match statement, or on failure at any point, we unbind the last binding made
    /// and take the next choice from the previous step if any (backtracking).
    /// </summary>
    internal class MatchStatement : QueryStatement
    {
        internal const long
            BindingTable = -490, // long ExplicitRowSet
            GDefs = -210,   // CTree<long,TGParam>
            MatchFlags = -496, // Bindings=1,Body=2,Return=4,RowType=8
            MatchList = -491, // CList<long> GqlMatch
            Trail = -493, // CList<TNode> count
            Truncating = -492; // BTree<long,(long,long)> EdgeType (or 0L), lm QlValue, ord QlValue
        internal CTree<long, TGParam> gDefs =>
            (CTree<long, TGParam>)(mem[GDefs] ?? CTree<long, TGParam>.Empty);
        internal CList<long> matchList =>
            (CList<long>)(mem[MatchList] ?? CList<long>.Empty);
        internal CTree<long, bool> where => // GQL-169
            (CTree<long, bool>)(mem[RowSet._Where] ?? CTree<long, bool>.Empty);
        internal long body => (long)(mem[Procedure.Body] ?? -1L);
        internal BTree<long, (long, long)> truncating =>
            (BTree<long, (long, long)>)(mem[Truncating] ?? BTree<long, (long, long)>.Empty);
        internal long bindings => (long)(mem[BindingTable] ?? -1L);
        [Flags]
        internal enum Flags { None = 0, Bindings = 1, Body = 2, Return = 4, Schema = 8 }
        internal Flags flags => (Flags)(mem[MatchFlags] ?? Flags.None);
        internal bool optional => (bool)(mem[Domain.Optional] ?? false);
        internal int size => (int)(mem[RowSetSection.Size] ?? 0); // see NestedStatement._Obey()
        internal CList<TNode> trail => (CList<TNode>)(mem[Trail] ?? CList<TNode>.Empty);
        /// <summary>
        /// This private field is modified only at the start of _Obey
        /// </summary>
        BTree<long,(int,Domain)> truncator = BTree<long,(int,Domain)>.Empty;
        public MatchStatement(Context cx, BTree<long, (long, long)>? tg, CTree<long, TGParam> gs, CList<long> ge,
            BTree<long, object> m)
            : this(cx.GetUid(), cx, tg, gs, ge, m)
        { }
        MatchStatement(long dp, Context cx, BTree<long, (long, long)>? tg, CTree<long, TGParam> gs, CList<long> ge,
    BTree<long, object> m)
            : base(dp, _Mem(dp, cx, m, tg, gs, ge))
        {
            cx.Add(this);
        }
        public MatchStatement(long dp, BTree<long, object>? m = null) : base(dp, m??BTree<long, object>.Empty)
        { }
        static BTree<long, object> _Mem(long dp, Context cx, BTree<long, object> m, BTree<long, (long, long)>? tg,
            CTree<long, TGParam> gs, CList<long> ge)
        {
            var ch = false;
            for (var b = gs.First(); b != null; b = b.Next())
            {
                cx.undefined -= b.key();
                ch = true;
            }
            if (cx.obs[(long)(m[BindingTable] ?? -1L)] is BindingRowSet bs)
                cx.Add(bs);
            m += (Gql, GQL.MatchStatement);
            m += (GDefs, gs);
            if (tg is not null)
                m += (Truncating, tg);
            var f = (Flags)(m[MatchFlags] ?? Flags.None);
            for (var b = gs.First(); b != null && f == Flags.None; b = b.Next())
                if (b.value().value != "")
                    f |= Flags.Bindings;
            if (ge.Length == 1 && cx.obs[ge[0]] is GqlMatch gm
                && gm.matchPatterns.Length == 1 && cx.obs[gm.matchPatterns[0]] is MatchPattern ga
                && ga.numPaths > 0)
                m += (RowSetSection.Size, ga.numPaths);
            m += (MatchFlags, f);
            m += (MatchList, ge);
            if (ch)
                cx.NowTry();
            return m;
        }
        internal override Basis New(BTree<long, object> m)
        {
            return new MatchStatement(defpos, m);
        }
        public static MatchStatement operator +(MatchStatement et, (long, object) x)
        {
            var d = et.depth;
            var m = et.mem;
            var (dp, ob) = x;
            if (et.mem[dp] == ob)
                return et;
            if (ob is DBObject bb && dp != _Depth)
            {
                d = Math.Max(bb.depth + 1, d);
                if (d > et.depth)
                    m += (_Depth, d);
            }
            return (MatchStatement)et.New(m + x);
        }

        public static MatchStatement operator +(MatchStatement e, (Context, long, object) x)
        {
            var d = e.depth;
            var m = e.mem;
            var (cx, p, o) = x;
            if (e.mem[p] == o)
                return e;
            if (o is long q && cx.obs[q] is DBObject ob)
            {
                d = Math.Max(ob.depth + 1, d);
                if (d > e.depth)
                    m += (_Depth, d);
            }
            return (MatchStatement)e.New(m + (p, o));
        }
        internal override DBObject New(long dp, BTree<long, object> m)
        {
            return new MatchStatement(dp, m);
        }
        public bool Done(Context cx)
        {
            return size>0 && cx.obs[bindings] is BindingRowSet se && se.rows.Count >= size;
        }
        /// <summary>
        /// We traverse the given patterns in the order given, matching with possible database nodes as we move.
        /// The patterns and the set of TGParams are in this MatchStatement.
        /// The database graph is in ac.db.graphs and ac.db.nodeids.
        /// The handling of a binding variable x defined within a path pattern is quite tricky: 
        /// during the path matching process x stands for a simple value 
        /// (a single node, or an expression evalated from its properties),
        /// But, as a field of the path value p, p.x is an array of the values constructed so far.
        /// In the explicit rowset, RETURN, WHERE, or the body statement of the MATCH, x will be an array
        /// for the current binding set.
        /// Accordingly, the MatchStatement defines such x as array types, except within the body of DbNode.
        /// At the end of a pattern, in PathStep, we change the binding to contain the array values instead,
        /// getting the values for earlier pattern matching from ac.paths.
        /// This means if ps is a PathStep, the datatype of the binding associated with x will change in ps.Next
        /// from (T) to (T array) for all non-path x named in xn.state for some xn in ps.sp.pattern.
        /// </summary>
        /// <param name="cx">The context</param>
        /// <param name="ef">following accessing statements</param>
        /// <returns>the context</returns>
        public override Context _Obey(Context cx)
        {
            //    cx.binding += cx.values;
            var r = false;
            if (cx.obs[bindings] is RowSet brs && brs.rows?.Count > 0)
            {
                cx.result = brs;
                return cx;
            }
            for (var b = cx.undefined.First(); b != null; b = b.Next())
                if (cx.obs[b.key()] is SqlReview sr)
                {
                    var ns = cx.names;
                    DBObject v = sr;
                    string? nm = null;
                    long? t = null;
                    string warn = "";
                    for (var c = sr.chain?.First(); c != null; c = c.Next())
                        if (c.value() is Ident id && ns[id.ident].Item2 is long cp
                            && cx._Ob(cp) is DBObject nv)
                        {
                            t ??= cp;
                            v = nv;
                            nm = id.ident;
                            warn += '.' + nm;
                            ns = nv.domain.names ?? Names.Empty;
                        }
                    Console.WriteLine("Review of " + warn);
                    var tg = t ?? -1L;
                    if (v is TableColumn tc)
                        v = new SqlField(sr.defpos, nm ?? "", tc.seq, tg, tc.domain, tg);
                    else
                    {
                        cx.Add(sr + (ObInfo._Names, cx.names));
                        continue;
                    }
                    if (sr.alias != null)
                        v += (_Alias, sr.alias);
                    cx.undefined -= sr.defpos;
                    cx.Replace(sr, v);
                }
            // Graph expression and Database agree on the set of NodeType and EdgeTypeNames
            // Traverse the given graphs, binding as we go
            var ac = new LabelledActivation(cx, "Match")
                {
                    binding = cx.binding,
                    result = cx.result
                };
            // Parse any truncating expressions
            for (var b = truncating.First(); b != null; b = b.Next())
            {
                var (i, d) = b.value();
                if ((ac.obs[i] as QlValue)?.Eval(cx) is not TInt lm || (ac.obs[d] as QlValue)?.Eval(cx) is not TChar qc) throw new PEException("PE60801");
                var il = lm.ToInt() ?? throw new PEException("PE60802");
                var pd = new Parser(cx, qc.ToString());
                if (cx._Ob(b.key()) is Table nt)
                    pd.cx.AddDefs(0L,nt);
                var rt = BList<DBObject>.Empty;
                while (pd.tok == Qlx.Id)
                {
                    rt += ac._Ob(pd.ParseOrderItem(BTree<long,object>.Empty)) ?? SqlNull.Value;
                    if (pd.tok == Qlx.COMMA)
                        pd.Next();
                    else
                        break;
                }
                var od = (rt.Length == 0) ? Domain.Content : new Domain(ac.GetUid(), ac, Qlx.ROW, rt, rt.Length);
                truncator += (b.key(), (il, od));
            }
            var pre = ((Transaction)ac.db).physicals.Count;
            if (cx.result is not RowSet incoming || incoming is EmptyRowSet)
                incoming = new TrueRowSet(cx);
            _step = 0;
            for (var pb = incoming.First(cx); pb != null; pb = pb.Next(cx))
            {
                ac.binding += pb.values;
                ac.values += pb.values;
                var gf = matchList.First();
                var ms = this + (Trail,CList<TNode>.Empty);
                var tf = trail.Length;
                if (ac.obs[gf?.value() ?? -1L] is GqlMatch sm)
                    for (var ab = sm.matchPatterns.First(); (!r) && ab != null; ab = ab.Next())
                        if (ac.obs[ab.value()] is MatchPattern sa)
                        {
                            var xf = sa.matchExps.First();
                            sa += (MatchPattern.TrailFrom, tf);
                            if (gf is not null && xf is not null)
                                r = ms.ExpNode(ac, new ExpStep(sa, xf, ab.Next(),
                                    new GraphStep(sa, gf.Next(), new EndStep(sa,body),body),body), null, TNull.Value, null);
                        }
            }
            cx.obs = ac.obs;
            cx.result = cx.obs[bindings] as RowSet;
            if (cx.result is BindingRowSet bs)
                cx.Add(bs + (RowSet._Built, true));
            var ps = ((Transaction)ac.db).physicals;
            if (ac.paths!=CTree<long,CTree<long,CTree<long,(int,CTree<long,TypedValue>)>>>.Empty
                    && DoExclusions(cx.result as RowSet, ac, cx) is RowSet rs)
            {
                var bl = BList<(long, TRow)>.Empty;
                var bt = CTree<CTree<long, TypedValue>, bool>.Empty;
                var ej = 0;
                var er = new BindingRowSet(cx, cx.GetUid(), rs);
                for (var b = rs.First(ac); b != null; b = b.Next(cx))
                    if (!bt.Contains(b.values))
                    {
                        bt += (b.values, true);
                        bl += (ej++, b);
                        er += (cx, b);
                    }
                cx.Add(er);
                ac.result = er;
                cx.obs += (bindings, er);
            }
            if (gDefs == CTree<long, TGParam>.Empty) 
                cx.result = ac.result = new TrueRowSet(cx); 
            ac.SlideDown();
            cx.funcs = ac.funcs;
            cx.obs = ac.obs;
            cx.db = ac.db;
            cx.funcs = ac.funcs;
            return cx;
        }
        internal RowSet? DoExclusions(RowSet? rs,Context ac,Context cx)
        {
            for (var b = ac.paths.First(); b != null; b = b.Next())
                if (ac.obs[b.key()] is GqlPath gp && rs is RowSet ba)
                {
                    var bl = BList<(long, TRow)>.Empty;
                    for (var c = b.value().First(); c != null; c = c.Next())
                        for (var d = c.value().First(); d != null; d = d.Next())
                        {
                            for (var e = ba.First(ac); e != null; e = e.Next(ac))
                            {
                                for (var f = d.value().Item2.First(); f != null; f = f.Next())
                                    if (e[f.key()].CompareTo(f.value()) != 0)
                                        goto skip;
                                bl += (bl.Length, e);
                            skip:;
                            }
                        }
                    var ers = new ExplicitRowSet(rs.scope,ac.GetUid(), ac, ba, bl);
                    ac.Add(ers);
                    cx.Add(ers);
                    rs = ers;
                }
            return rs;
        }
        /// <summary>
        /// The Match implementation uses continuations as in Scheme or Haskell.
        /// Step is a linked list of things to do.
        /// At any step in the match, one of the matching methods
        /// ExpNode, DbNode or PathNode
        /// is called, with a continuation parameter (a Step) specifying what to do if the match succeeds.
        /// Step.Next says what to do in that case: and may call the next matching method if any,
        /// AddRow, or if neither of these is appropriate, will do nothing.
        /// Of course, when calling the next matching method, we set up its Step.
        /// As a valueType, on each success the stack grows, and corresponds to the trail.
        /// </summary>
        internal abstract class Step(long e)
        {
            public long _e = e;
            /// <summary>
            /// The parameters are (maybe) a Step, and the current end state of the match 
            /// </summary>
            /// <param name="cx">The context</param>
            /// <param name="cn">A continuation if provided</param>
            /// <param name="tok">A token indicating the match state</param>
            /// <param name="pd">The current last matched node if any</param>
            public abstract bool Next(Context cx, MatchStatement ms, 
                Step? cn, GqlNode? px, TNode? pd, Qlx match=Qlx.TRUE);
            public virtual Step? Cont => null;
            protected static string Show(ABookmark<int, long>? b)
            {
                var sb = new StringBuilder();
                var cm = '[';
                for (; b != null; b = b.Next())
                {
                    sb.Append(cm); cm = ',';
                    sb.Append(Uid(b.value()));
                }
                if (cm == '[') sb.Append(cm); sb.Append(']');
                return sb.ToString();
            }
        }
        /// <summary>
        /// EndStep is the final entry in any continuation and includes computation of the (source row of) RETURN.
        /// In a complex situation there may be several possibly alternative RETURNS, 
        /// and all such must be placed in the binding table.
        /// </summary>
        internal class EndStep(MatchPattern sa,long e) : Step(e)
        {
            public MatchPattern pattern = sa;
            /// <summary>
            /// On success we call AddRow
            /// </summary>
            public override bool Next(Context cx, MatchStatement _ms, Step? cn, GqlNode? px, 
                TNode? pd, Qlx match = Qlx.TRUE)
            {
                bool r = false;
                for (var b = _ms.where.First(); b != null; b = b.Next())
                    if (cx.obs[b.key()] is SqlValueExpr se && se.Eval(cx) != TBool.True)
                        return r;
                if (match!=Qlx.FALSE || _ms.optional)
                    r = _ms.AddRow(cx,pattern);
                return r;
            }
            public override string ToString()
            {
                return "End";
            }
        }
        /// <summary>
        /// GraphStep contains the remaining alternative matchexpressions in the MatchStatement.
        /// A GraphStep precedes the final EndStep, but there may be others?
        /// </summary>
        internal class GraphStep(MatchPattern sa, ABookmark<int, long>? graphs, Step n,long e) : Step(e)
        {
            internal readonly ABookmark<int, long>? matchPatterns = graphs; // the current place in the MatchStatement
            readonly MatchPattern pattern = sa;
            readonly Step next = n; // the continuation
            /// <summary>
            /// On Success we go on to the next matchexpression if any.
            /// Otherwise we have succeeded and call next.Next.
            /// </summary>
            public override bool Next(Context cx, MatchStatement _ms, Step? cn, GqlNode? px, 
                TNode? pd, Qlx match = Qlx.TRUE)
            {
                var r = false;
                if ((!_ms.Done(cx)) && cx.obs[matchPatterns?.value() ?? -1L] is GqlMatch sm)
                {
                    for (var ab = sm.matchPatterns.First(); ab != null; ab = ab.Next())
                        if (cx.obs[ab.value()] is MatchPattern sa)
                        {
                            cx.binding -= sa.pathId;
                            var af = sa.matchExps.First();
                            var an = new GraphStep(pattern, matchPatterns?.Next(), next,next._e);
                            r = _ms.ExpNode(cx, new ExpStep(pattern, af, ab.Next(), an,next._e), 
                                null, TNull.Value, null);
                        }
                }
                else if (match!=Qlx.FALSE||_ms.optional)
                    r = next.Next(cx, _ms, cn, px, pd, match);
                return r;
            }
            public override Step? Cont => next;
            public override string ToString()
            {
                var sb = new StringBuilder("Graph");
                sb.Append(Show(matchPatterns));
                sb.Append(','); sb.Append(next.ToString());
                return sb.ToString();
            }
        }
        /// <summary>
        /// This is the most common matching method.
        /// matches.value() if not null should be a GqlNode, GqlEdge, or GqlPath 
        /// (if ExpNode finds it is a GqlPath it sets up PathNode to follow it).
        /// </summary>
        internal class ExpStep(MatchPattern sa, ABookmark<int, long>? m, ABookmark<int,long>?ab, 
            Step n,long e) : Step(e)
        {
            public MatchPattern patt = sa;
            public ABookmark<int, long>? matches = m; // the current place in the matchExp
            public ABookmark<int, long>? matchPatterns => ab; // the rest of the matchPatterns
            public Step next = n; // the continuation
            /// <summary>
            /// On Success we go on to the next element in the match expression if any.
            /// Otherwise the expression has succeeded and we call next.Next.
            /// </summary>
            public override bool Next(Context cx, MatchStatement _ms, Step? cn, GqlNode? pg,
                TNode? pd, Qlx match = Qlx.TRUE)
            {
                var r = false;
                if (!_ms.Done(cx) && matches != null)
                    r = _ms.ExpNode(cx, new ExpStep(patt, matches, ab, cn ?? next, _e), pg,
                        (pg is GqlReference gr) ? gr.postCon :
                        (pg is GqlEdge pe) ? pe.postCon :
                        (match == Qlx.WITH) ? TBool.True : TNull.Value, pd);
                else
                    r = next.Next(cx, _ms, null, pg, pd, Qlx.WITH);
                return r;
            }
            public override Step? Cont => next;
            public override string ToString()
            {
                var sb = new StringBuilder("Exp");
                sb.Append(" Patt "); sb.Append(Uid(patt.defpos));
                sb.Append(Show(matches));
                sb.Append(",Alts");
                sb.Append(Show(matchPatterns));
                sb.Append(','); sb.Append(next.ToString());
                return sb.ToString();
            }
        }
        /// <summary>
        /// PathStep contains details of a path pattern, and may insert a new copy
        /// of itself in the continuation if a further repeat is possible.
        /// 3 Step classes: PathFirstStep, PathStep, PathLastStep
        /// </summary>
        internal class PathFirstStep(MatchPattern sa, GqlPath s, int i, TypedValue cr, GqlNode? pg,
            Step n,long e) : Step(e)
        {
            public MatchPattern alt = sa;
            public GqlPath sp = s; // the repeating pattern spec
            public int im = i; // the iteration count
            public TypedValue pc = cr; // the prior connector if any
            public GqlNode? xn = pg;
            public Step next = n; // the continuation
            public CTree<long, TGParam> state = s.state; 
            public override bool Next(Context cx,MatchStatement _ms, Step? cn, GqlNode? px,TNode? pd, Qlx match = Qlx.TRUE)
            {
                return _ms.ExpNode(cx, (ExpStep)next, px as GqlPath, pc, pd);
            }
            public override Step? Cont => next;
            public override string ToString()
            {
                var sb = new StringBuilder("First"+((alt.mode == Qlx.NONE) ? "Path" : alt.mode.ToString()));
                sb.Append(im);
                sb.Append(Show(sp?.pattern.First()));
                sb.Append(','); sb.Append(next.ToString());
                return sb.ToString();
            }
        }
        internal class PathLastStep(MatchPattern sa, GqlPath s, TypedValue cr, TNode st, ABookmark<int, long>? m, int i, 
            Step n,long e) 
            : Step(e)
        {
            public MatchPattern alt = sa;
            public GqlPath sp = s;
            public TypedValue pc = cr;
            public TNode start = st;
            public ABookmark<int, long>? matches = m; // rest of the enclosing MatchgExp
            public int im = i;
            public Step next = n; // the continuation
            /// <summary>
            /// The quantifier specifies minimum and maximum for the iteration count.
            /// Depending on this value we may recommence the pattern.
            /// When this is done (backtracking) we announce success of the repeating pattern
            /// and call next.Next()
            /// </summary>
            public override bool Next(Context cx, MatchStatement _ms, Step? cn, GqlNode? px, TNode? pd, Qlx match = Qlx.TRUE)
            {
                var r = false;
                if (sp.inclusionMode != Qlx.ANY && pd?.defpos is long pp)
                {
                    var cl = cx.paths[sp.defpos] ?? CTree<long,CTree<long,(int,CTree<long, TypedValue>)>>.Empty;
                    var cs = cl[start.defpos] ?? CTree<long, (int,CTree<long, TypedValue>)>.Empty;
                    var (ln, ce) = (cs.Contains(pp))?cs[pp]:(0, CTree<long, TypedValue>.Empty);
                    var inc = sp.inclusionMode switch
                    {
                        Qlx.SHORTEST => im <= ln,
                        Qlx.LONGEST => im >= ln,
                        _ => false
                    };
                    if (inc)
                        cx.paths += (sp.defpos, cl + (start.defpos, cs + (pp,(im, cx.binding))));
                    cx.binding += (sp.defpos, new TRow(sp.domain, cx.values)); // is this good enough?
                }
                if (_ms.Done(cx))
                    return next.Next(cx, _ms, cn, px, pd);
                var i = im + 1;
                if (i >= sp.quantifier.Item1 && pd is not null)
                    r = next.Next(cx, _ms, cn, px, pd, match);
                // now see if we need to repeat the match process for this path pattern
                if (match!=Qlx.FALSE && (i < sp.quantifier.Item2 || sp.quantifier.Item2 < 0) && pd is not null)
                    r = _ms.PathFirstNode(cx, new PathFirstStep(alt, sp, i, pc, px, 
                        new PathLastStep(alt, sp, pc, start, matches, i, next,_e),_e), pd);
                return r;
            }
            public override Step? Cont => next;
            public override string ToString()
            {
                var sb = new StringBuilder("Last"+((alt.mode == Qlx.NONE) ? "Path" : alt.mode.ToString()));
                sb.Append(im);
                sb.Append(Show(sp?.pattern.First()));
                sb.Append(','); sb.Append(next.ToString());
                return sb.ToString();
            }
        }
        /// <summary>
        /// NodeStep receives a list of possible database nodes from ExpNode, and
        /// checks these one by one.
        /// </summary>
        internal class NodeStep(MatchPattern sa, GqlNode x, ABookmark<long, TableRow>? no,Step n) 
            : Step(n._e)
        {
            public MatchPattern alt = sa;
            public ABookmark<long, TableRow>? nodes = no;
            public GqlNode xn = x;
            public Step next = n;
            /// <summary>
            /// On each success we call the continuation
            /// </summary>
            public override bool Next(Context cx, MatchStatement _ms, Step? cn, GqlNode? pg, TNode? pd, Qlx match = Qlx.TRUE)
            {
                var r = false;
                if (match==Qlx.TRUE||_ms.optional)
                     r = _ms.ExpNode(cx, (ExpStep)next, pg, xn.postCon, pd);
                return r;
            }
            public override Step? Cont => next;
            public override string ToString()
            {
                var sb = new StringBuilder("Node");
                sb.Append(Uid(xn.defpos)); sb.Append(':');
                var cm = '[';
                for (var b = nodes; b != null; b = b.Next())
                {
                    sb.Append(cm); cm = ',';
                    sb.Append(Uid(b.value().defpos));
                }
                if (cm == '[') sb.Append(cm); sb.Append(']');
                sb.Append(','); sb.Append(next.ToString());
                return sb.ToString();
            }
        }
        /// <summary>
        /// A the end of the matchstatement, all bindings have been achieved, and we
        /// add a row to the MatchStatement's rowSet. If there are executable statements
        /// appended to the Match, we execute them for the current row of the binding table.
        /// </summary>
        /// <param name="cx">The context</param>
        bool AddRow(Context cx,MatchPattern patt)
        {
            for (var b = where.First(); b != null; b = b.Next()) // GQL-169
                if (cx.obs[b.key()]?.Eval(cx) != TBool.True)
                    return false;
            if (patt.pathId >= 0)
                cx.binding += (patt.pathId, new TList(trail,patt.trailFrom));
            // everything has been checked
            if (flags == Flags.None)
                cx.val = TBool.True;
            var n = 0;
            if ((flags.HasFlag(Flags.Bindings) || flags.HasFlag(Flags.Schema))
                && cx.obs[bindings] is BindingRowSet ers)
            {
                var rr = new TRow(ers, cx.binding);
                ers += (cx, rr);
                cx.result = (Domain)cx.Add(ers);
                cx.values += cx.binding;
                n = (int)ers.rows.Count;
            }
            if (cx.obs[body] is Executable e)
                cx = e._Obey(cx);
            if (flags == Flags.None)
                cx.val = TBool.True;
            return patt.mode==Qlx.ANY && patt.numPaths != 0 && n >= patt.numPaths;
        }
        static int _step = 0; // debugging assistant
        /// <summary>
        /// We work through the given graph expression in the order given. 
        /// For each expression node xn, there is at most one next node nx to move to. 
        /// In ExpNode we will compute a set ds of database nodes that can correspond with xn.
        /// If xn is not a Path, then we calculate ds and call DbNode for the first of ds.
        /// If xn is a Path, we push it on the path stack with a count of 0, and use the previous ds.
        /// There is a set gDefs(xn) of TGParams defined at xn, which can be referenced later.
        /// </summary>
        /// <param name="cx">The Context</param>
        /// <param name="be">The Step: current state</param>
        /// <param name="gp">The current GqlNode if a path pattern follows</param>
        /// <param name="cr">If pd is a TEdge, the postCon connector from its GqlEdge</param>
        /// <param name="pd">The previous database node if any</param>
        bool ExpNode(Context cx, ExpStep be, GqlNode? gp, TypedValue cr, TNode? pd)
        {
            var r = false;
            if (cx.obs[be.matches?.value() ?? -1L] is not GqlNode xn)
                return be.next.Next(cx, this, null, null, pd);
            cx.conn.Awake();
            var qd = pd;
            if (xn is GqlEdge)
                cr = xn.preCon;
            var step = ++_step;
            if (xn is GqlPath sp && sp.pattern.First() is ABookmark<int, long> ma && pd is not null)
            {
                // additions to the path binding happen in PathStep.Next()
                // here we just ensure that the required arrays have been initialised
                cr = (cx.obs[ma.Next()?.value() ?? -1L] as GqlEdge)?.preCon ?? throw new DBException("42000");
                return PathFirstNode(cx, new PathFirstStep(be.patt, sp, 0, cr, gp,
                    new PathLastStep(be.patt, sp, cr, pd, be.matches?.Next(), 0,
                    new ExpStep(be.patt, be.matches?.Next(), be.matchPatterns, be.next, be._e), be._e), be._e), pd);
            }
            // We have a current node xn, but no current dn yet. Initialise the set of possible d to empty. 
            var ds = BTree<long, TableRow>.Empty; // the set of database nodes that can match with xn
            if (cr == TNull.Value)
                cr = xn.preCon;
            if (cr == TBool.True && pd != null)
                ds += (pd.defpos, pd.tableRow);
            else if (cr is TConnector po && pd!=null && pd.dataType is Table bt)
            {
                if (po.cp > 0)
                {
                    if (pd.tableRow.vals[po.cp]?.ToLong() is long pp
                    && cx.db.objects[po.rd.defpos] is Table tb && tb.tableRows[pp] is TableRow pr)
                        ds += (pp, pr);
                    else
                    {
                        for (var pa = bt.sindexes[pd.defpos]?[po.cp]?.First(); pa != null; pa = pa.Next())
                            if (cx.db.objects[xn.domain.defpos] is Table ct && ct.tableRows[pa.key()] is TableRow rr)
                                ds += (rr.defpos, rr);
                    }
                }
                else
                {
                    for (var b = bt.refCols.First(); b != null; b = b.Next())
                        if (cx.db.objects[b.key()] is TableColumn c
                            && cx.db.objects[c.tabledefpos] is Table t)
                            for (var d = bt.sindexes[pd.defpos]?[c.defpos]?.First(); d != null; d = d.Next())
                                if (bt.Connects(cx, po, t, c) && t.tableRows[d.key()] is TableRow pr)
                                    ds += (pr.defpos, pr);
                    for (var b = bt.colRefs.First(); b != null; b = b.Next())
                        for (var d = b.value().First(); d != null; d = d.Next())
                            if (cx.db.objects[b.key()] is Table t && cx.db.objects[d.key()] is TableColumn c
                               && bt.Connects(cx, po, t, c)
                               && pd.tableRow?.vals[d.key()]?.ToLong() is long pa
                               && t.tableRows[pa] is TableRow tr)
                                ds += (tr.defpos, tr);
                }
            }
            else if (xn is GqlReference gr)
            {
                if (cx.binding[gr.refersTo] is TNode tr)
                    ds += (gr.refersTo, tr.tableRow);
                else if (cx.obs[gr.refersTo] is QlValue qv && qv.Eval(cx) is TypedValue uv)
                {
                    if (uv is TNode ur)
                        ds += (gr.refersTo, ur.tableRow);
                    else if (uv is TInt ir && ir.ToLong() is long il
                        && cx._Ob(qv.domain.target) is Table it
                        && it.tableRows[il] is TableRow vr)
                        ds += (gr.refersTo, vr);
                }
                else if (pd is TEdge te && te.dataType is Table et && et.infos[et.definer] is ObInfo ei
                    && ei.metadata.Contains(Qlx.REFERENCES) == true && cr is TConnector ec)
                    //     for (var b = (et.metadata[Qlx.EDGETYPE] as TSet)?.First(); b != null; b = b.Next())
                    for (var c = Connects(cx, et, ec).First(); c != null; c = c.Next())
                    {
                        if (c.key() is TConnector x
                                && (x.rd as Table)?.GetS(cx,
                                    pd?.tableRow.vals[x.cp] as TInt)
                               is TableRow yn)
                            ds += (yn.defpos, yn);
                    }
            }
            else if (xn.name is string xs && xs != "" && cx.obs[cx.names[xs].Item2] is QlInstance qi
                && cx.values[qi.sPos] is TRef tf && cx.db.objects[tf.dataType.elType?.defpos ?? -1L] is Table ft
                && ft.tableRows[tf.value] is TableRow fr)
                ds += (fr.defpos, fr);
            else if (pd is not null && pd.dataType is Table pe && pe.refCols.Count > 0)
            {
                if (cr == TNull.Value)
                    for (var b = pe.sindexes[pd.defpos]?.First(); b != null; b = b.Next())
                    {
                        if (cx.db.objects[b.key()] is TableColumn bc && cx.db.objects[bc.tabledefpos] is Table bn)
                            for (var c = b.value()?.First(); c != null; c = c.Next())
                            {
                                if (bn.tableRows[c.key()] is TableRow br)
                                    ds += (br.defpos, br);
                            }
                    }
                else if (cr is TConnector ed && pd.defpos != pd.dataType.defpos)
                {
                    for (var b = pe.colRefs.First(); b != null; b = b.Next())
                        for (var c = b.value().First(); c != null; c = c.Next())
                            if (Connects(ed, ed.q))
                                if (ed.cn == "" || ed.cn.ToUpper() == cx.NameFor(c.key())?.ToUpper())
                                    if ((cx.db.objects[b.key()] as Table)?.GetS(cx, pd.tableRow.vals[c.key()] as TInt)
                                   is TableRow tn)
                                        ds += (tn.defpos, tn);
                }
            }
            else if (pd is not null && pd.defpos == pd.dataType.defpos) // rowType case
            {
                if (pd.dataType is Table pg)
                {
                    for (var b = pg.sindexes.First(); b != null; b = b.Next())
                        if ((cx._Ob(b.key()) as Table)?.Schema(cx) is TableRow tx)
                            ds += (tx.defpos, tx);
                }
            }
            else if (pd is not null && pd.dataType is Table pn)
            {
                var ctr = CTree<Domain, int>.Empty;
                var tg = truncator != CTree<long, (int, Domain)>.Empty;
                ds = Traverse(cx, this, xn, truncator, cr, pd, pn, ctr, ds);
                for (var b = pn.super.First(); b != null; b = b.Next())
                    if (cx._Ob(b.key().defpos) is Table ps)
                        ds = Traverse(cx, this, xn, truncator, cr, pd, ps, ctr, ds);
            }
            else if (be.matches?.Next()?.value() is long p && cx.obs[p] is GqlEdge ee
                && cx.binding[ee.idValue] is TRow ne && ee.preCon is TConnector pc
                && ne.values[pc.cp] is TRef tp && tp.ToLong() is long tq
                && FindTableRow(cx, xn, pc.rd?.defpos ?? -1L, tq) is TableRow nr)
                ds = new(tq, nr);
            else if (gp != null && gp.postCon is TConnector cb && pd != null // check the edge connection if specified
    && cr == TNull.Value && cx.db.objects[pd.tableRow.tabledefpos] is Table pt)
            {
                var bc = cx.db.objects[cb.cp] as TableColumn ?? throw new PEException("PE4782");
                if (bc.domain.kind != Qlx.REF) throw new PEException("PE4783");
                if (pd.tableRow.vals[bc.defpos]?.ToLong() is long vp
                        && cx.db.objects[bc.domain.elType?.defpos ?? -1L] is Table vt
                        && vt.tableRows[vp] is TableRow vr)
                    ds += (vp, vr);
            }
            // use Label, Label expression, xn's domain, or all node/edge types, and the properties specified
            else if (ds.Count == 0)
                ds = xn.For(cx, this, xn, ds);
            var df = ds.First();
            if (df == null && optional)
                be.next.Next(cx, this, be.next, null, null, Qlx.FALSE);
            else if (df != null && !Done(cx))
                return DbNode(cx, new NodeStep(be.patt, xn, df,
                    new ExpStep(be.patt, be.matches?.Next(), be.matchPatterns, be.next, be._e)), qd);
            return r;
        }
        TableRow? FindTableRow(Context cx, GqlNode x, long ct, long p)
        {
            var nt = cx._Ob(ct) as Table;
            var gt = cx.graphType;
            if (x.domain.defpos > 0 && cx._Ob(x.domain.defpos) is Table xt)
            {
                if (nt is not null && !xt.EqualOrStrongSubtypeOf(nt))
                    return null;
                if (gt?.elementTypes.Contains(xt.NameFor(cx))==true)
                    return xt.tableRows[p];
            }
            if (nt?.defpos > 0L  && gt?.elementTypes.Contains(nt.NameFor(cx))==true)
                return nt.tableRows[p];
            if (gt is not null)
            {
                for (var b = gt.elementTypes.First(); b != null; b = b.Next())
                    if (cx._Ob(cx.role.dbobjects[b.key()]) is Table t
                        && t.tableRows[p] is TableRow r)
                        return r;
            }
            else
            {
                for (var b = cx.role.nodeTypes?.First(); b != null; b = b.Next())
                    if (cx._Ob(b.value()) is Table t
                        && t.tableRows[p] is TableRow r)
                        return r;
                for (var b = cx.role.edgeTypes?.First(); b != null; b = b.Next())
                    if (cx._Ob(b.value()) is Table t
                        && t.tableRows[p] is TableRow r)
                        return r;
            }
            return null;
        }
        bool Connects(TConnector ec,Qlx q)
        {
            return ec.q switch
            {
                Qlx.ARROW or Qlx.RARROW or Qlx.TO => q == Qlx.TO,
                Qlx.RARROWBASE or Qlx.ARROWBASE or Qlx.FROM => q==Qlx.FROM,
                Qlx.TILDE or Qlx.ARROWBASETILDE or Qlx.RBRACKTILDE or Qlx.WITH => q == Qlx.WITH,
                _ => false
            };
        }
        static BTree<long,TableRow> Traverse(Context cx,MatchStatement ms,GqlNode xn, BTree<long,(int,Domain)> tr,
            TypedValue cr, TNode pd, Table pn,CTree<Domain,int> ctr,BTree<long,TableRow>ds)
        {
            if (pn.defpos < 0 && xn.domain.kind == Qlx.UNION)
            {
                for (var b = xn.domain.operands.First(); b != null; b = b.Next())
                    if (b.key() is Table nl
                       && cx.graphType?.elementTypes.Contains(nl.NameFor(cx)) ==true)
                        ds = Traverse(cx, ms, xn, tr, cr, pd, nl, ctr, ds);
                return ds;
            }
            var la = tr.Contains(Domain.TypeSpec.defpos) ? tr[Domain.TypeSpec.defpos].Item1 : int.MaxValue;
            for (var b = (cx.db.objects[pn.defpos] as Table)?.sindexes[pd.tableRow.defpos]?.First();
                 b != null; b = b.Next())
                if (cx._Ob(b.key()) is TableColumn cc && cx._Ob(cc.tabledefpos) is Table rt
                   && cx.graphType?.elementTypes.Contains(rt.NameFor(cx)) ==true)
                {
                    if (xn.preCon is TConnector tc && tc.cp != cc.defpos)
                       continue;  
                    if (rt.NameFor(cx) is string ne && xn.domain.NameFor(cx) is string nx
                    && (ne == "" || nx == "" || // ne == nx)
                        xn.domain.EqualOrStrongSubtypeOf(rt)))
                    {
                        var lm = tr.Contains(rt.defpos) ? tr[rt.defpos].Item1 : int.MaxValue;
                        for (var c = b.value().First(); c != null; c = c.Next())
                            if (rt.tableRows[c.key()] is TableRow dr
                                && lm-- > 0 && la-- > 0)
                                ds += (dr.defpos, dr);
                    }
                    else if (xn.domain.kind == Qlx.UNION)
                    {
                        for (var d = xn.domain.operands.First(); d != null; d = d.Next())
                            if (rt.EqualOrStrongSubtypeOf(d.key()) && d.key().representation.Contains(cc.defpos))
                            {
                                var lm = tr.Contains(rt.defpos) ? tr[rt.defpos].Item1 : int.MaxValue;
                                for (var c = b.value().First(); c != null; c = c.Next())
                                    if (rt.tableRows[c.key()] is TableRow dr
                                        && lm-- > 0 && la-- > 0)
                                        ds += (dr.defpos, dr);
                            }
                    }
                }
            return ds;
        }
        static CTree<Domain,int> AddIn1(CTree<Domain,int> ctr,Table tb)
        {
            ctr += (tb, ctr[tb] + 1);
            for (var b = tb.super.First(); b != null; b = b.Next())
                if (b.key() is Table t)
                    ctr = AddIn1(ctr, t);
            return ctr;
        }
        bool Trunc1(CTree<Domain,int> ctr,Table st)
        {
            if (truncator.Contains(st.defpos) && ctr[st] >= truncator[st.defpos].Item1)
                return true;
            for (var b = st.super.First(); b != null; b = b.Next())
                if (b.key() is Table t)
                    return Trunc1(ctr, t);
            return false;
        }
        /// <summary>
        /// For each dn in ds:
        /// If xn's specific properties do not match dx's then backtrack.
        /// We bind each t in t(xn), using the values in dn.
        /// If DbNode matches, it calls ExpNode for the next expression, 
        /// or the next expression from the Pop(), or AddRow if there is none.
        /// After AddRow if there is a Path in progress, try a further repeat of the paterrn.
        /// </summary>
        /// <param name="cx">The context</param>
        /// <param name="bn">Step gives current state of the match</param>
        /// <param name="pd">If not null, the previous matching node</param> 
        bool DbNode(Context cx, NodeStep bn, TNode? pd, QlValue? pa=null)
        {
            var r = false;
            int step;
            var ob = cx.binding;
            var ov = cx.values;
            var anymatch = false;
            TNode? dn = null;
            var ns = bn.nodes;
            var ms = this;
            var ot = trail;
            while ((!r) && ns is not null)
            {
                var match = true;
                step = ++_step;
                if (ns?.value() is not TableRow tr)
                    goto backtrack;
                if (cx._Ob(tr.tabledefpos) is not Table dt)
                    goto backtrack;
                var oc = cx.binding;
                ov = cx.values;
                dn = dt.Node(cx, tr);
                if (dn is null)
                    goto another;
                if (bn.alt.mode == Qlx.TRAIL && dn is TEdge && cx.binding[pa?.defpos??-1L] is TRow pv 
                    && pv.HasNode(dn))
                    goto another;
                if (bn.alt.mode == Qlx.ACYCLIC && dn is not null && cx.binding[pa?.defpos??-1L] is TRow pw
                    && pw.HasNode(dn) == true)
                    goto another;
                if (dn is not null)
                {
                    if (dn.defpos!=pd?.defpos) // don't duplicate the last node in the path after PathLastStep
                        ms += (Trail, ot + dn);
                    if (pa is not null && cx.binding[pa.defpos] is TRow pu)
                    {
                        pu += (cx, dn);
                        cx.binding += (pa.defpos, pu);
                    }
                    if (!ms.DoBindings(cx, bn, bn.xn, dn))
                        goto another;
                    if (bn.xn is GqlReference && dn is TEdge de && de.dataType is Table et
                        && et.infos[et.definer] is ObInfo ei
                        && bn.xn.preCon is TConnector xc)
                    {
                        var conn = false;
                        for (var b = et.colRefs.First(); b != null; b = b.Next())
                            for (var c = b.value().First(); c != null; c = c.Next())
                                if (Connects(xc, xc.q)
                                && dn.tableRow.vals[c.key()]?.ToLong() == pd?.defpos)
                                conn = true;
                        if (!conn)
                            goto another;
                    }
                    if (!bn.xn.CheckProps(cx, ms, dn))
                        goto another;
                    cx.values += (bn.xn.defpos, dn);
                }
                goto next;
            another:
                //             db = db?.Next();
                cx.binding = oc;
                cx.values = ov;
                //             if (db!= null)
                //                goto LoopB;
                goto backtrack;
            next:
                if (match)
                    anymatch = true;
                r = bn.next.Next(cx, ms, null, bn.xn, dn, match ? Qlx.TRUE : Qlx.FALSE);
            backtrack:
                cx.binding = ob; // unbind all the bindings from this recursion step
                if (Done(cx))
                    break;
                ns = ns?.Next();
            }
            if (optional && !anymatch)
                r = bn.next.Next(cx, ms, null, bn.xn, dn, Qlx.FALSE);
            cx.binding = ob;
            return r;
        }
        static TRow PathInit(Context cx, TRow pa, ABookmark<int, long> ma, int d)
        {
            for (var c = ma; c != null; c = c.Next())
                if (cx.obs[c.value()] is GqlNode cn)
                {
                    if (cn is GqlPath sp && sp.pattern.First() is ABookmark<int, long> sm)
                        pa = PathInit(cx, pa, sm, d + 1);
                    else
                        for (var b = cn.state.First(); b != null; b = b.Next())
                            if (b.value() is TGParam tg && b.key() >= 0L && cx.obs[tg.uid] is QlValue sv
                                    && sv.defpos >= ma.value() && !pa.values.Contains(sv.defpos))
                            {
                                var ta = new TArray(sv.domain);
                                for (var e = 0; e < d; e++)
                                    ta = new TArray(ta.dataType);
                                pa += (cx, sv.defpos, ta);
                            }
                }
            return pa;
        }
        bool PathFirstNode(Context cx, PathFirstStep bp, TNode dn)
        {
            var r = false;
            var step = ++_step;
            var ob = cx.binding;
            //          var ot = cx.paths[bp.pattern.defpos];
            var fb = bp.sp.pattern.First();
            if (cx.obs[fb?.value() ?? -1] is not GqlNode xi)
                goto backtrack;
            if (!DoBindings(cx, bp, xi, dn))
                goto backtrack;
            if (!xi.CheckProps(cx, this, dn))
                goto backtrack;
            if (fb?.Next() is not ABookmark<int, long> fn) goto backtrack;
            if (cx.obs[fn.value()] is GqlNode xn && bp.sp is GqlPath sp
                && (bp.im < sp.quantifier.Item2 || sp.quantifier.Item2 < 0))
                r = ExpNode(cx, new ExpStep(bp.alt, fn, null, bp.next,bp._e), xi, bp.pc, dn); // use ordinary ExpNode for the internal pattern
                                                                                                // dn must be an edge
                                                                                                // and xn must be an GqlEdge
        backtrack:
            cx.binding = ob; // unbind all the bindings from this recursion step
            return r;
        }
        /// <summary>
        /// When we match a database node we process the binding information in the GqlNode:
        /// All local bindings are simple values at this stage.
        /// </summary>
        /// <param name="cx">The context</param>
        /// <param name="xn">The GqlNode or GqlEdge or GqlPath</param>
        /// <param name="dn">The current database node (TNode or TEdge)</param>
        bool DoBindings(Context cx, Step st, GqlNode xn, TNode dn)
        {
            var nd = dn._Names(cx);
            cx.values += dn.tableRow.vals;
            for (var b = xn.domain.names.First(); b != null; b = b.Next())
                if (b.value().Item2 is long xu && nd[b.key()].Item2 is long nu && nu > 0L
                    && nu != xu)
                    cx.values += (xu, cx.values[nu] ?? TNull.Value);
            if (xn is GqlReference gr)
            {
                if (cx.binding[gr.refersTo] is TNode no && no.defpos != dn.defpos)
                    return false;
                cx.binding += (gr.refersTo, dn);
            }
            if (xn.state != CTree<long, TGParam>.Empty && dn.dataType is Table nt)
            {
                var bi = cx.binding;
                if (nt.names is Names ns)
                    for (var b = xn.docValue?.First(); b != null; b = b.Next())
                        if (gDefs[b.value().defpos] is TGParam tg
                            && b.key() is string n
                            && ns?[n].Item2 is long np
                            && (dn.tableRow.vals[np]??cx._Ob(np)?.Eval(cx)) is TypedValue tv)
                        {
                            if (tg.type.HasFlag(TGParam.Type.Group))
                            {
                                var ta = bi[tg.uid] as TArray ?? new TArray(tv.dataType);
                                bi += (tg.uid, ta + (cx, ta.Length, tv));
                            }
                            else if (cx.binding[tg.uid] is TypedValue bv && bv != TNull.Value)
                            {
                                if (bv.CompareTo(tv) != 0)
                                    return false;
                            }
                            else 
                                bi += (tg.uid, tv);
                        }
                for (var b = xn.state.First(); b != null; b = b.Next())
                {
                    TypedValue tv = TNull.Value;
                    if (b.value() is TGParam tg)
                   {
                        switch (b.key())
                        {
                            case -(long)Qlx.Id: /* tv = dn;*/ break;
                            case -(long)Qlx.TYPE: //tv = new TChar(nt.name); break;
                                {
                                    tv = new TChar(SubType(cx, nt, dn).name);
                                    break;
                                }
                            default:
                                {
                                    if (tg.type.HasFlag(TGParam.Type.Type))
                                        tv = new TChar(SubType(cx, nt, dn).name); 
                                    else if (b.key() == xn.defpos)
                                        tv = dn;
                                    break;
                                }
                        }
                        if (tv != TNull.Value && !cx.role.dbobjects.Contains(tg.value))
                        {
                            if (tg.type.HasFlag(TGParam.Type.Group))
                            {
                                var ta = bi[tg.uid] as TArray ?? new TArray(tv.dataType);
                                bi += (tg.uid, ta + (cx, ta.Length, tv));
                            }
                            else if (cx.obs[tg.uid] is not FormalParameter)
                                bi += (tg.uid, tv);
                        }
                    }
                }
                cx.binding = bi;
            }
            return true;
        }
        CTree<TypedValue, bool> Connects(Context cx,Table et, TConnector cr)
        {
            var r = CTree<TypedValue, bool>.Empty;
            var ei = et.infos[et.definer] ?? throw new PEException("PE69102");
            for (var b = (ei.metadata[Qlx.REFERENCES] as TSet)?.First(); b != null; b = b.Next())
                if (b.Value() is TConnector tc
                    && tc.cn != "" && (cr.cn == "" || cr.cn.ToUpper() == tc.cn.ToUpper())
                    && tc.q == cr.q switch
                    {
                        Qlx.ARROWBASE or Qlx.RARROW => Qlx.TO,
                        Qlx.ARROW or Qlx.RARROWBASE => Qlx.FROM,
                        Qlx.TILDE or Qlx.ARROWBASETILDE or Qlx.RBRACKTILDE => Qlx.WITH,
                        _ => Qlx.NO
                    })
                    r += (tc,true);
            return r;
        }
        static Table SubType(Context cx, Table nt,TNode dn)
        {
            for (var b = nt.subtypes.First(); b != null; b = b.Next())
                if (cx.db.objects[b.key()] is Table st && st.tableRows.Contains(dn.defpos))
                    return SubType(cx, st, dn);
            return nt;
        }
        internal override DBObject _Replace(Context cx, DBObject was, DBObject now)
        {
            var r = (MatchStatement)base._Replace(cx, was, now);
            var ch = false;
            var ls = CList<long>.Empty;
            for (var b=matchList.First();b!=null;b=b.Next())
                if (cx.obs[b.value()] is MatchPattern sa)
                {
                    var a = sa.Replace(cx, was, now);
                    if (a != sa)
                        ch = true;
                    ls += a.defpos;
                }
            var tg = BTree<long, (long, long)>.Empty;
            for (var b=truncating.First();b!=null;b=b.Next())
            {
                var (i, d) = b.value();
                var k = b.key();
                long nk = k;
                if (cx.obs[k] is Table)
                    nk = cx.done[k]?.defpos ?? k;
                var nd = cx.Replaced(d);
                tg += (k, (i, d));
            }
            return ch?cx.Add(r+(MatchList,ls)):r;
        }
        public override string ToString()
        {
            var sb = new StringBuilder(base.ToString());
            sb.Append(' '); sb.Append(domain);
            if (optional) sb.Append(" OPTIONAL");
            sb.Append(" GDefs (");
            sb.Append(gDefs);
            sb.Append(')');
            sb.Append(" Graphs (");
            var cm = "";
            for (var b=matchList.First();b!=null;b=b.Next())
            {
                sb.Append(cm); cm = ",";
                sb.Append(Uid(b.value()));
            }
            sb.Append(')');
            if (where != CTree<long, bool>.Empty)
            {
                sb.Append(" Where "); sb.Append(where);
            }
            if (body>=0)
            {
                sb.Append(" Body "); sb.Append(Uid(body));
            }
            if (bindings>=0)
            {
                sb.Append(" Bindings "); sb.Append(Uid(bindings));
            }
            if (size!=0)
            {
                sb.Append(" size "); sb.Append(size);
            }
            return sb.ToString();
        }
    }
    /// <summary>
    /// To follow the GQL spec we construct triples for binary operations such as 
    /// (composite query expression) UNION (composite query primary>)
    /// Each such triple will have a defpos.Many of the non-terminals are heavily overloaded, 
    /// and we are not as fussy as the GQL spec, so we give Executable an extra property Gql as a constraint. 
    /// For example in this case we will receive a current working table and we will apply 
    /// GQL.CompositeQueryExpression to it when it is referenced by this triple.
    /// Sometime we might check the syntax rules.
    /// </summary>
    internal enum GQL
    {
        AbbreviatedEdgePattern,
        AbsoluteCatalogSchemaReference,
        AggregateFunction,
        AggregatingValueExpression,
        AllDifferentPredicate,
        AmbientLinearDataModifyingStatement,
        AmbientLinearDataModifyingStatementBody,
        AmbientLinearQueryStatement,
        ApproximateNumericType,
        BinaryExactNumericType,
        BindingTableExpression,
        BindingTableReference,
        BindingTableReferenceValueType,
        BindingTableType,
        BindingVariable,
        BindingVariableReference,
        BindingVariableDefinition,
        BooleanType,
        BooleanValueExpression,
        ByteStringType,
        CallCatalogModifyingProcedureStatement,
        CallDataModifyingProcedureStatement,
        CallProcedureStatement,
        CallQueryStatement,
        CaseAbbreviation,
        CaseExpression,
        CaseSpecfication,
        CastSpecification,
        CatalogGraphTypeParentAndName,
        CatalogObjectParentReference,
        CatalogProcedureParentAndName,
        CatalogSchemaParentAndName,
        CharacterStringType,
        ClosedDynamicUnionType,
        ClosedEdgeReferenceValueType,
        ClosedNodeReferenceValueType,
        CommonValueExpression,
        ComparisonPredicate,
        CompositeQueryExpression,
        CompositeQueryPrimary,
        CompositeQueryStatement,
        ConditionalStatement,
        ConditionalStatementElseClause,
        ConditionalStatementResult,
        ConditionalStatementWhenClause,
        ConstructedValueType,
        CreateGraphStatement,
        CreateGraphTypeStatement,
        CreateSchemaStatement,
        DateTimeValueExpression,
        DecimalExactNumericType,
        DeleteStatement,
        DelimitedBindingTableName,
        DelimitedGraphName,
        DirectedPredicate,
        DropGraphStatement,
        DropGraphTypeStatement,
        DropSchemaStatement,
        DropStatement,
        DurationValueExpression,
        DynamicPropertyValueType,
        DynamicUnionType,
        EdgePattern,
        EdgeReferenceValueType,
        EdgeTypeFiller,
        EdgeTypeImpliedContent,
        EdgeTypeKeyLabelSet,
        EdgeTypeLabelSet,
        EdgeTypePattern,
        EdgeTypePhrase,
        EdgeTypePhraseFiller,
        EdgeTypePropertyTypes,
        EdgeTypeSpecification,
        ElementIdFunction,
        ExistsPredicate,
        ElementPattern,
        ElementPatternPredicate,
        ElementPatternWhereClause,
        ElementPropertySpecification,
        ElementTypeList,
        ElementTypeSpecification,
        ElementVariableDeclaration,
        ExactNumericType,
        FieldTypesSpecification,
        FilterStatement,
        FocusedLinearDataModifyingStatement,
        FocusedLinearDataModifyingProcedureSpecification,
        FocusedLinearDataModifyingStatementBody,
        FocusedLinearQueryAndPrimitiveResultStatementPart,
        FocusedLinearQueryStatement,
        FocusedNestedDataModifyingProcedureSpecification,
        FocusedNestedQuerySpecification,
        FocusedPrimitiveResultStatement,
        ForStatement,
        FullEdgePattern,
        GraphExpression,
        Graph,
        GraphPatternBindingTable,
        GraphReference,
        GraphReferenceValueType,
        GraphTypeReference,
        GraphTypeSpecificationBody,
        GraphVariableDefinition,
        ImmaterialValueType,
        InsertEdgePattern,
        InsertEdgePointingLeft,
        InsertEdgePointingRight,
        InsertEdgeUndirected,
        InsertGraphPattern,
        InsertNodePattern,
        InsertPathPattern,
        InsertPathPatternList,
        InsertStatement,
        LabelAndPropertySetSpecification,
        LabelConjunction,
        LabelDisjunction,
        LabeledPredicate,
        LabelExpression,
        LabelPrimary,
        LabelSetPhrase,
        LabelSetSpecification,
        LabelTerm,
        LetStatement,
        LetValueExpression,
        LetVariableDefinitionList,
        LimitClause,
        LinearCatalogModifyingStatement,
        LinearDataModifyingStatement,
        LinearQueryStatement,
        ListValueConstructor,
        ListValueExpression,
        ListValueType,
        MatchStatement,
        NestedBindingTableQuerySpecification,
        NestedDataModifyingProcedureSpecification,
        NestedGraphTypeSpecification,
        NestedProcedureSpecification,
        NestedQuerySpecification,
        NodePattern,
        NodeReferenceValueType,
        NodeTypeFiller,
        NodeTypeImpliedContent,
        NodeTypeKeyLabelSet,
        NodeTypeLabelSet,
        NodeTypePattern,
        NodeTypePhrase,
        NodeTypePhraseFiller,NodeTypePropertyTypes,
        NodeTypeSpecification,
        None, // default value
        NonParenthesizedValueExpression,
        NonParenthesizedValueExpressionPrimarySpecialCase,
        NormalizedPredicate,
        NullPredicate,
        NumericType,
        NumericValueExpression,
        NumericValueFunction,
        ObjectExpressionPrimary,
        ObjectNameOrBindingVariable,
        OffsetClause,
        OpenDynamicUnionType,
        OpenEdgeReferenceValueType,
        OpenNodeReferenceValueType,
        OptionalMatchStatement,
        OrderByAndPageStatement,
        OrderByClause,
        ParenthesizedValueExpression,
        PathConcatenation,
        PathFactor,
        PathMultisetAlternation,
        PathPattern,
        PathPatternExpression,
        PathPatternUnion,
        PathPrimary,
        PathTerm,
        PathValueConcatenation,
        PathValueConstructor,
        PathValueExpression,
        PathValuePrimary,
        PathValueType,
        PredefinedType,
        PrimitiveCatalogModifyingStatement,
        PrimitiveDataModifyingStatement,
        PrimitiveQueryStatement,
        PrimitiveResultStatement,
        ProcedureReference,
        PropertyExistsPredicate,
        PropertyReference,
        PropertyTypeList,
        PropertyTypesSpecification,
        RecordConstructor,
        RecordExpression,
        RecordType,
        ReferenceParameterSpecification,
        ReferenceValueExpression,
        ReferenceValueType,
        RelativeCatalogSchemaReference,
        RemoveStatement,
        SamePredicate,
        SchemaReference,
        SearchCondition,
        SearchedCase,
        SearchedConditionalStatement,
        SearchedWhenClause,
        SelectGraphMatch,
        SelectQuerySpecification,
        SelectStatement,
        SetStatement,
        SignedBinaryExactNumericType,
        SimpleCase,
        SimpleCatalogModifyingStatement,
        SimpleDataModifyingStatement,
        SimpleLinearDataAccessingStatement,
        SimpleLinearQueryStatement,
        SimpleMatchStatement,
        SimpleQueryStatement,
        SimpleWhenClause,
        SimplifiedContents,
        SimplifieedMultisetAlternnation,
        SimplifiedPathPatternExpression,
        SimplifiedPathUnion,
        SimplifiedQuantified,
        SimplifiedSecondary,
        SimplifiedTerm,
        SimplifiedTertiary,
        StringValueExpression,
        SourceDestimationPredicate,
        SubstitutedParameterReference,
        TemporalType,
        UnsignedBinaryExactNumericType,
        UnsignedValueSpecfication,
        UseGraphClause,
        ValueVariableDefinition,
        ValueExpression,
        ValueExpressionPrimary,
        ValueQueryExpression,
        ValueType,
        ValueTypePredicate,
        WhereClause
    }
}