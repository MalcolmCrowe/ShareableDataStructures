using Pyrrho.Common;
using Pyrrho.Level2;
using Pyrrho.Level3;
using Pyrrho.Level5;
using System.Collections;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics.Arm;
using System.Security.Cryptography;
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
    /// An LL(1) Parser deals with all Sql statements from various sources.
    /// 
    /// Entries to the Parser from other files are marked internal or public
    /// and can be distinguished by the fact that they create a new Lexer()
    /// 
    /// Most of the grammar below comes from the SQL standard
    /// the comments are extracts from Pyrrho.doc synopsis of syntax
    /// 
    /// Many SQL statements parse to Executables (can be placed in stored procedures etc)
    /// Can then be executed imediately depending on parser settings.
    /// 
    /// Some constructs get parsed during database Load(): these should never try to change the rowType
    /// </summary>
	internal class Parser
    {
        internal const long
            QueryList = -318; // bool   do not restore names at commas
        /// <summary>
        /// cx.obs contains DBObjects currently involved in the query (except ad-hoc Domains).
        /// Domains are mostly unknown during query analysis: their "defining position"
        /// will be the lexical position of a DBObject being constructed in the parse.
        /// Any identifiers in the parse will be collected in cx.defs: if unknown their
        /// domain will usually be Domain.Content.
        /// </summary>
        public Context cx; // updatable: the current state of the parse
        /// <summary>
        /// The lexer breaks the input into tokens for us. During parsing
        /// lxr.val is the object corresponding to the current token,
        /// lxr.start and lxr.pos delimit the current token
        /// </summary>
		internal Lexer lxr;
        /// <summary>
        /// The current token
        /// </summary>
		internal Qlx tok;
        public Parser(Database da, Connection con)
        {
            cx = new Context(da, con)
            {
                db = da.Transact(da.nextId, con)
            };
            lxr = new Lexer(cx, "");
        }
        public Parser(Context c)
        {
            cx = c;
            lxr = new Lexer(cx, "");
        }
        /// <summary>
        /// Create a Parser for Constraint definition
        /// </summary>
        /// <param name="_cx"></param>
        /// <param name="src"></param>
        /// <param name="infos"></param>
        public Parser(Context _cx, Ident src)
        {
            cx = _cx.ForConstraintParse();
            cx.parse = ExecuteStatus.Parse;
            lxr = new Lexer(cx, src);
            tok = lxr.tok;
        }
        public Parser(Context _cx, string src)
        {
            cx = _cx.ForConstraintParse();
            lxr = new Lexer(cx, new Ident(src, cx.db.nextStmt));
            tok = lxr.tok;
        }
        /// <summary>
        /// Create a Parser for Constraint definition
        /// </summary>
        /// <param name="rdr"></param>
        /// <param name="scr"></param>
        /// <param name="tb"></param>
        public Parser(Reader rdr, Ident scr)
            : this(rdr.context, scr)
        { }
        internal long LexDp()
        {
            return (cx.parse==ExecuteStatus.Obey||cx.parse==ExecuteStatus.Http) ? lxr.Rowid
                : (cx.parse == ExecuteStatus.Prepare) ? cx.nextHeap++
                : cx.GetUid();
        }
        internal long LexLp()
        {
            return (cx.parse==ExecuteStatus.Parse || cx.parse == ExecuteStatus.Compile)?
                lxr.pos:lxr.Rowid;
        }
        /// <summary>
        /// Move to the next token
        /// </summary>
        /// <returns></returns>
		internal Qlx Next()
        {
            tok = lxr.Next();
            return tok;
        }
        /// <summary>
        /// Match any of a set of token types
        /// </summary>
        /// <param name="s">the tree of token types</param>
        /// <returns>whether the current token matched any of the set</returns>
		bool Match(params Qlx[] s)
        {
            string a = "";
            if (tok == Qlx.Id)
            {

                a = lxr.val.ToString().ToUpper();
            }
            for (int j = 0; j < s.Length; j++)
            {
                if (tok == s[j])
                    return true;
                if (a.CompareTo(s[j].ToString()) == 0)
                {
                    lxr.tok = tok = s[j];
                    return true;
                }
            }
            return false;
        }
        /// <summary>
        /// Raise a syntax error if the current token does not match a given set
        /// </summary>
        /// <param name="t">the tree of token types</param>
        /// <returns>the token that matched</returns>
		internal Qlx Mustbe(params Qlx[] t)
        {
            int j;
            string s = "";
            if (tok == Qlx.Id)
                s = lxr.val.ToString().ToUpper();
            for (j = 0; j < t.Length; j++)
            {
                if (tok == t[j])
                    break;
                var a = tok == Qlx.Id;
                var b = s == t[j].ToString();
                if (a && b)
                {
                    tok = t[j];
                    break;
                }
            }
            if (j >= t.Length)
            {
                string str = "";
                for (int k = 0; k < t.Length; k++)
                {
                    if (k > 0)
                        str += ", ";
                    str += t[k].ToString();
                }
                string ctx = (lxr.pos >= lxr.input.Length) ? "EOF" : new string(lxr.input, lxr.start, lxr.pos - lxr.start);
                throw new DBException("42161", str, ctx).Mix();
            }
            Next();
            return t[j];
        }
        /// <summary>
        /// Parse Sql input
        ///     Sql = SqlStatement [‘;’] .
        /// The type of database modification that may occur is determined by db.parse.
        /// </summary>
        /// <param name="sql">the input</param>
        /// <param name="xp">the expected valueType type (default is Domain.Content)</param>
        /// <returns>The modified Database and the new uid highwatermark </returns>
        public Database ParseSql(string sql, Domain xp)
        {
            cx.result = null;
            cx.binding = CTree<long, TypedValue>.Empty;
            if (PyrrhoStart.ShowPlan)
                Console.WriteLine(sql);
            // first check for a JSON procedure call
      //      if (sql.StartsWith('{'))
     //           return ParseJSONCall(sql);
            // Normal SQL client command
            lxr = new Lexer(cx, sql, cx.db.lexeroffset);
            var e = Executable.Empty;
            tok = lxr.tok;
            while (StartStatement())
            {
                e = ParseStatements(BTree<long,object>.Empty);
                for (var b = cx.forReview.First(); b != null; b = b.Next())
                    if (cx.obs[b.key()] is QlValue k)
                        for (var c = b.value().First(); c != null; c = c.Next())
                            if (cx.obs[c.key()] is RowSet rs)
                                rs.Apply(new BTree<long, object>(RowSet._Where, new CTree<long, bool>(k.defpos, true)),
                                    cx);
                if (cx.undefined != CTree<long, long>.Empty)
                    throw new DBException("42112", cx.obs[cx.undefined.First()?.key() ?? -1L]?.mem[ObInfo.Name] ?? "?");
                if (cx.parse==ExecuteStatus.Obey)
                {
                    var ac = new LabelledActivation(cx, "");
                    var na = e._Obey(ac);
                    if (na == ac && ac.signal != null)
                        ac.signal.Throw(ac);
                    cx = na.SlideDown();
                    cx.obs = na.obs;
                } 
                if (tok == Qlx.SEMICOLON) // tolerate a final ;
                    Next();
            }
            if (tok != Qlx.EOF)
                {
                    string ctx = new(lxr.input, lxr.start, lxr.pos - lxr.start);
                    throw new DBException("42000", ctx).ISO();
                }
            if (LexDp() > Transaction.TransPos)  // if sce is uncommitted, we need to make space above nextIid
                cx.db += (Database.NextId, cx.db.nextId + sql.Length);
            return cx.db;
        }
        Database ParseJSONCall(string jd)
        {
            var d = new TDocument(jd);
            if (d[0] is TDocument ps && ps.First() is ABookmark<int,(string,TypedValue)> bm)
            {
                var (pn, pr) = bm.value();
                if (pr is TDocument pd && cx.role.procedures[pn] is CTree<CList<Domain>, long> bp)
                {
                    for (var b = bp.First(); b != null; b = b.Next())
                        if (cx._Ob(b.value()) is Procedure proc)
                        {
                            var qr = CList<long>.Empty;
                            var oc = cx.values;
                            var ac = new LabelledActivation(cx, proc.name ?? DBObject.Uid(proc.defpos));
                            for (var c = proc.ins.First(); c != null; c = c.Next())
                                if (proc.framing.obs[c.key()] is FormalParameter fp
                                        && fp.name is string fn && pd[fn] is TypedValue v)
                                    qr += ac.Add(new SqlLiteral(cx.GetUid(), v)).defpos;
                                else goto tryanother;
                            var r = proc.Exec(ac, qr).db;
                            cx.values = oc;
                            return r;
                                tryanother:;
                        }
                    throw new DBException("42108", pn);
                }
            }
            return cx.db;
        }
        public Database ParseQl(string ql)
        {
            if (PyrrhoStart.ShowPlan)
                Console.WriteLine(ql);
            lxr = new Lexer(cx, ql, cx.db.lexeroffset);
            tok = lxr.tok;
            do
            {
                var e = ParseStatement(BTree<long, object>.Empty);
          /*      if (cx.parse==ExecuteStatus.Obey)
                {
                    var pr = new LabelledActivation(cx, "");
                    var na = e._Obey(pr, null);
                    if (na == pr && pr.signal != null)
                        pr.signal.Throw(pr);
                    cx = na.SlideDown();
                } */
                //      cx.valueType = e.defpos;
                if (tok == Qlx.SEMICOLON)
                    Next();
            } while (tok != Qlx.EOF);
            if (LexDp() > Transaction.TransPos)  // if sce is uncommitted, we need to make space above nextIid
                cx.db += (Database.NextId, cx.db.nextId + ql.Length);
            return cx.db;
        }
        /// <summary>
        /// Add the parameters to a prepared statement
        /// </summary>
        /// <param name="pre">The object with placeholders</param>
        /// <param name="s">The parameter strings concatenated by |</param>
        /// <returns>The modified database and the new uid highwatermark</returns>
        public Database ParseSql(PreparedStatement pre, string s)
        {
            cx.binding = CTree<long, TypedValue>.Empty;
            cx.result = null;
            cx.Add(pre);
            cx.Add(pre.framing);
            lxr = new Lexer(cx, s, cx.db.lexeroffset, true);
            tok = lxr.tok;
            var b = cx.FixLl(pre.qMarks).First();
            for (; b != null && tok != Qlx.EOF; b = b.Next())
                if (b.value() is long p)
                {
                    var v = lxr.val;
                    var lp = LexDp();
                    if (Match(Qlx.DATE, Qlx.TIME, Qlx.TIMESTAMP, Qlx.INTERVAL))
                    {
                        Qlx tk = tok;
                        Next();
                        v = lxr.val;
                        if (tok == Qlx.CHARLITERAL)
                        {
                            Next();
                            v = new SqlDateTimeLiteral(lp, cx,
                                new Domain(lp, tk, BTree<long, object>.Empty), v.ToString()).Eval(cx);
                        }
                    }
                    else
                        Mustbe(Qlx.BLOBLITERAL, Qlx.NUMERICLITERAL, Qlx.REALLITERAL,
                            // Qlx.DOCUMENTLITERAL,
                            Qlx.CHARLITERAL, Qlx.INTEGERLITERAL);
                    cx.values += (p, v);
                    Mustbe(Qlx.SEMICOLON);
                }
            if (!(b == null && tok == Qlx.EOF))
                throw new DBException("33001");
            cx.QParams(); // parm SqlLiterals that are QParams with actuals
            cx = pre.target?._Obey(cx) ?? cx;
            return cx.db;
        }
        /// <summary>  
        /// </summary>
        /// <param name="xp">A Domain or ObInfo for the expected valueType of the Executable</param>
        /// <param name="procbody">If true, we are parsing a routine body (SQl-style RETURN)</param>
        /// <returns>The Executable results of the Parse</returns>
        public Executable ParseStatement(BTree<long, object> m)
        {
            if (m.Contains(Domain.Optional) &&
                !Match(Qlx.CALL, Qlx.MATCH, Qlx.LBRACE, Qlx.LPAREN, Qlx.BEGIN))
                throw new DBException("42000", "OPTIONAL");
            var xp = m[DBObject._Domain] as Domain ?? Domain.Null;
            var lp = LexDp();
            if (StartStatement())
                switch (tok)
                {
                    case Qlx.ALTER: ParseAlter(); return Executable.Empty;
                    case Qlx.AT:
                        {
                            Next();
                            var sn = new Ident(this);
                            Mustbe(Qlx.Id);
                            var sc = cx.role.catalog[sn.ident] as TSchema
                                ?? throw new DBException("42107", sn.ident);
                            var sa = ParseStatement(m);
                            return (Executable)cx.Add(sa + (Executable.ValueType, sc));
                        }
                    case Qlx.BEGIN: return ParseNestedStatement(m);
                    case Qlx.BINDING:
                        {
                            Next();
                            ParseBindingVariableDefinitions(m);
                            return ParseStatement(BTree<long, object>.Empty);
                        }
                    case Qlx.BREAK: return ParseBreakLeave();
                    case Qlx.CALL: return ParseCallStatement(m); //return Executable.None;  // some GQL TBD
                    case Qlx.CASE: return ParseCaseStatement(m);
                    case Qlx.CLOSE: return ParseCloseStatement();
                    case Qlx.COMMIT:
                        Next();
                        if (Match(Qlx.WORK))
                            Next();
                        if (cx.parse == ExecuteStatus.Obey)
                            cx.db.Commit(cx);
                        else
                            throw new DBException("2D000", "Commit");
                        break;
                    case Qlx.CREATE: return ParseCreateClause(); // some GQL TBD
                    case Qlx.DECLARE: return ParseDeclaration();  // might be for a handler
                    case Qlx.DELETE: return ParseSqlDelete(m);
                    case Qlx.DETACH: goto case Qlx.DELETE;
                    case Qlx.DROP: ParseDropStatement(); return Executable.Empty; // some GQL TBD
                    case Qlx.EOF: return Executable.Empty;
                    case Qlx.EXCEPT: return ParseCompositeQueryStatement(m);
                    case Qlx.FETCH: Next();
                        if (Match(Qlx.FIRST))
                            goto case Qlx.ORDER;
                        return ParseFetchStatement(m);
                    case Qlx.FILTER: return ParseFilter();
                    case Qlx.FINISH: return ParseReturn(m);
                    case Qlx.FOR: return ParseForStatement(m);
                    case Qlx.GET: return ParseGetDiagnosticsStatement();
                    case Qlx.GRANT: return ParseGrant();
                    case Qlx.GRAPH: // TBD
                    case Qlx.Id: return ParseLabelledStatement(m);
                    case Qlx.IF: return ParseIfThenElseStmt(m);
                    case Qlx.INSERT: return ParseSqlInsert(m);
                    case Qlx.INTERSECT: return ParseCompositeQueryStatement(m);
                    case Qlx.ITERATE: return ParseIterate();
                    case Qlx.LBRACE: if (lxr.ch!='(') goto case Qlx.BEGIN;
                        return ParseInsertGraph();
                    case Qlx.LEAVE: return ParseBreakLeave();
                    case Qlx.LET: return ParseLet();
                    case Qlx.LIMIT: goto case Qlx.ORDER;
                    case Qlx.LOOP: return ParseLoopStatement(m);
                    case Qlx.LPAREN: goto case Qlx.BEGIN;
                    case Qlx.MATCH: return ParseMatchStatement(m + (DBObject.Scope,lp));
                    case Qlx.NODETACH: goto case Qlx.DELETE;
                    case Qlx.OFFSET: goto case Qlx.ORDER;
                    case Qlx.OPEN: return ParseOpenStatement();
                    case Qlx.OPTIONAL:
                        {
                            Next();
                            m += (Domain.Optional, true);
                            if (tok == Qlx.MATCH)
                                return ParseMatchStatement(m);
                            if (tok == Qlx.CALL)
                                return ParseCallStatement(m);
                            var bb = Mustbe(Qlx.LPAREN, Qlx.LBRACE);
                            var ms = ParseMatchStatement(m);
                            Mustbe((bb == Qlx.LPAREN) ? Qlx.RPAREN : Qlx.RBRACE);
                            return ms;
                        }
                    case Qlx.ORDER:
                        {
                            if (m.Contains(QlValue.Left)) // Leave ORDER for ParseCompositeQueryStatement
                                return EmptyStatement.Empty;
                            return ParseOrderAndPage(m);
                        }
                    case Qlx.OTHERWISE: return ParseCompositeQueryStatement(m);
                    case Qlx.PROPERTY:
                        Next();
                        if (tok == Qlx.GRAPH) goto case Qlx.GRAPH;
                        break;
                    case Qlx.REPEAT: return ParseRepeat(m);
                    case Qlx.REMOVE: goto case Qlx.DELETE; // some GQL TBD
                    case Qlx.RESIGNAL: return ParseSignal();
                    case Qlx.YIELD:
                    case Qlx.RETURN:
                        if (cx.bindings.Count==0 && m[Procedure.ProcBody] is bool b && b == true)
                            return ParseReturn(m);
                        if (m.Contains(QlValue.Left)) // leave RETURN for ParseCompositeQueryStatement
                            return EmptyStatement.Empty;
                        if (cx.bindings.Count > 0)
                            cx.anames += cx.names;
                        return ParseSelectStatement(m);
                    case Qlx.REVOKE: return ParseRevoke();
                    case Qlx.ROLLBACK:
                        Next();
                        if (Match(Qlx.WORK))
                            Next();
                        var e = new RollbackStatement(LexDp());
                        cx.exec = e;
                        if (cx.parse == ExecuteStatus.Obey && cx.db is Transaction)
                            cx = new Context(cx.db.Rollback(), cx.conn);
                        else
                            cx.Add(e);
                        cx.exec = e;
                        return e;
                    case Qlx.SCHEMA:
                        return ParseSchemaStatement(m);
                    case Qlx.SELECT:
                        return ParseSelectStatement(m); // single TBD
                    case Qlx.SET:
                        return ParseAssignment();  // and see ParseSqlSet, some GQL TBD
                    case Qlx.SIGNAL: return ParseSignal();
                    case Qlx.SKIP: goto case Qlx.ORDER;
                    //GQL case Qlx.START
                    case Qlx.TABLE:
                        {
                            Next();
                            var tn = new Ident(this);
                            Mustbe(Qlx.Id);
                            var tb = cx._Ob(cx.role.dbobjects[tn.ident]) as Table
                                ?? throw new DBException("42107", tn);
                            return (Executable)cx.Add(new QueryStatement(lp,
                                new BTree<long, object>(QueryStatement.Result, tb.RowSets(tn, cx, tb, -1L, 0L).defpos)));
                        }
                    case Qlx.EXPECT: ParseExpectation(m); return Executable.Empty;
                    case Qlx.UNION: return ParseCompositeQueryStatement(m);
                    case Qlx.UPDATE: (cx, var ue) = ParseSqlUpdate(m); return ue;
                    case Qlx.USE:
                        {
                            Next();
                            var ug = "/";
                            var sn = new Ident(this);
                            if (Match(Qlx.HOME_SCHEMA))
                            {
                                Next();
                                ug = cx.role.schema;
                            }
                            else if (Match(Qlx.HOME_GRAPH, Qlx.HOME_PROPERTY_GRAPH))
                            {
                                Next();
                                ug = cx.role.homeGraph;
                            }
                            else
                            {
                                Mustbe(Qlx.Id);
                                ug = sn.ident;
                            }
                            if (Match(Qlx.MATCH))
                            {
                                var ms = (MatchStatement)ParseStatement(m + (DBObject._Domain, xp));
                                return (Executable)cx.Add(new BuildGraph(cx, ug, ms));
                            }
                            else
                            {
                                m += (Executable.UseGraph, ug);
                                return (Executable)cx.Add(ParseStatement(m + (DBObject._Domain, xp)));
                            }
                        }
                    case Qlx.VALUE: goto case Qlx.BINDING;
                    case Qlx.VALUES: return ParseSelectStatement(m);
                    case Qlx.WHILE: return ParseSqlWhile(m);
                    case Qlx.WHEN: return ParseConditionalStmt(m);
                    case Qlx.WHERE: goto case Qlx.FILTER;
                    case Qlx.WITH: goto case Qlx.MATCH; // wow
                }
            throw new DBException("42000");
        }

        internal TypedValue ParseExpectation(BTree<long, object> m)
        {
            Next();
            cx.graph = cx.CurrentGraph();
            Ident? ei = null;
            var lp = lxr.start;
            try
            {
                if (Match(Qlx.Id))
                {
                    ei = new Ident(this);
                    Next();
                }

                var e = ParseStatement(m);
                Executable b = Executable.Empty;
                QlValue c = SqlNull.Ref;
                if (Match(Qlx.BECAUSE))
                {
                    Next();
                    b = ParseStatement(m);
                }
                var sc = new string(lxr.input, lp, lxr.start - 1);
                lp = lxr.start;
                var cs = "";
                if (Match(Qlx.REALLITERAL, Qlx.Id, Qlx.LPAREN))
                {
                    c = ParseSqlValue(m + (DBObject._Domain, Domain.Real));
                    cs = new string(lxr.input, lp, lxr.start - 1);
                }
                var np = cx.nextHeap;
                var ne = new TExpectation(new TInt(e.defpos), new TInt(b.defpos), new TInt(c.defpos));
                /*        var ph = new PExpect(Physical.Type.Expect, ei?.ident??"", sc, cs, 
                            cx.db.nextPos, cx, cx.graph.dataType.defpos, cx.db.nextStmt);
                        cx.Add(ph); */
                var cc = new string(lxr.input, lp, lxr.start);
                cx.graph = new TGraph(cx.graph.nodes, cx.graph.iri, cx.graph.scenarii + (cc, ne));
                return ne;
            }
            catch
            {
                var cc = new string(lxr.input, lp, lxr.start);
                var cr = new TChar(cc);
                cx.graph = new TGraph(cx.graph.nodes, cx.graph.iri, cx.graph.scenarii + (cc, cr));
                return cr;
            }
        }

        private Executable ParseSchemaStatement(BTree<long, object> m)
        {
            Next();
            var e = false;
            if (e = Match(Qlx.EXPECT))
                Next();
            if (Match(Qlx.LPAREN))
            {
                Next();
                if (Match(Qlx.COLON))
                {
                    Next();
                    var id = new Ident(this);
                    Mustbe(Qlx.Id);
                    if (cx.GetObject(id.ident) is Domain xp)
                        m += (DBObject._Domain, xp);
                }
                else
                {
                    var (tgs, svgs) = ParseGraphPattern(m);
                    m += (MatchStatement.MatchList, svgs);
                }
            }
            return new SchemaStatement(cx.GetUid(),cx,m) { expects = e };
        }

        bool StartStatement()
        { 
            return Match(Qlx.ALTER, Qlx.AT, Qlx.BEGIN, Qlx.BINDING, Qlx.BREAK, Qlx.CALL, 
                Qlx.CASE, Qlx.CREATE, Qlx.CLOSE, Qlx.COMMIT, Qlx.CREATE, Qlx.DECLARE, 
                Qlx.DELETE, Qlx.DETACH,Qlx.DROP, Qlx.EXCEPT,
                Qlx.FETCH, Qlx.FILTER, Qlx.FINISH, Qlx.FOR,
                Qlx.GET, Qlx.GRANT, Qlx.GRAPH, Qlx.IF, Qlx.INSERT, Qlx.INTERSECT, Qlx.ITERATE,
                Qlx.LBRACE, Qlx.LEAVE, Qlx.LET,  Qlx.LIMIT, Qlx.LOOP, Qlx.MATCH, Qlx.NODETACH,
                Qlx.OFFSET, Qlx.OPEN, Qlx.OPTIONAL, Qlx.ORDER, Qlx.PROPERTY, Qlx.REPEAT,
                Qlx.REMOVE, Qlx.RESIGNAL, Qlx.RETURN, Qlx.REVOKE, Qlx.ROLLBACK, Qlx.SCHEMA, Qlx.SELECT,
                Qlx.SET, Qlx.SIGNAL, Qlx.SKIP, Qlx.TABLE, Qlx.EXPECT,
                Qlx.UNION, Qlx.UPDATE, Qlx.USE, Qlx.VALUE,
                Qlx.VALUES, Qlx.WHEN, Qlx.WHERE, Qlx.WHILE, Qlx.WITH, Qlx.YIELD) || Match(Qlx.Id);
        }
        byte MustBeLevelByte()
        {
            byte lv;
            if (tok == Qlx.Id && lxr.val is TChar tc && tc.value.Length == 1)
                lv = (byte)('D' - tc.value[0]);
            else
                throw new DBException("4211A", tok.ToString());
            Next();
            return lv;
        }
        Level MustBeLevel()
        {
            Mustbe(Qlx.LEVEL);
            var min = MustBeLevelByte();
            var max = min;
            if (tok == Qlx.MINUS)
                max = MustBeLevelByte();
            var gps = BTree<string, bool>.Empty;
            if (Match(Qlx.GROUPS))
            {
                Next();
                while (tok == Qlx.Id && lxr.val is not null)
                {
                    gps += (lxr.val.ToString(), true);
                    Next();
                }
            }
            var rfs = BTree<string, bool>.Empty;
            if (Match(Qlx.REFERENCES))
            {
                Next();
                while (tok == Qlx.Id && lxr.val is not null)
                {
                    rfs += (lxr.val.ToString(), true);
                    Next();
                }
            }
            return new Level(min, max, gps, rfs);
        }
        /// <summary>
		/// Grant  = 	GRANT Privileges TO GranteeList [ WITH GRANT OPTION ] 
		/// |	GRANT Role_id { ',' Role_id } TO GranteeList [ WITH ADMIN OPTION ] 
        /// |   GRANT SECURITY Level TO User_id .
        /// </summary>
        Executable ParseGrant()
        {
            var lp = lxr.start;
            Next();
            if (Match(Qlx.SECURITY))
            {
                Next();
                var lv = MustBeLevel();
                Mustbe(Qlx.TO);
                var nm = lxr.val?.ToString() ?? throw new DBException("42135");
                Mustbe(Qlx.Id);
                var usr = cx._Ob(cx.db.roles[nm]) as User
                    ?? throw new DBException("42135", nm.ToString());
                if (cx.parse == ExecuteStatus.Obey && cx.db is Transaction tr)
                    cx.Add(new Clearance(usr.defpos, lv, tr.nextPos, tr));
            }
            Match(Qlx.OWNER, Qlx.USAGE);
            if (Match(Qlx.ALL, Qlx.SELECT, Qlx.INSERT, Qlx.DELETE, Qlx.UPDATE, Qlx.REFERENCES, 
                Qlx.OWNER, Qlx.TRIGGER, Qlx.USAGE, Qlx.EXECUTE, Qlx.GRAPH, Qlx.SCHEMA))
            {
                var priv = ParsePrivileges();
                if (Match(Qlx.ON))
                    Next();
                var (ob, _) = ParseObjectName();
                long pob = ob?.defpos ?? 0;
                Mustbe(Qlx.TO);
                var grantees = ParseGranteeList(priv);
                bool opt = ParseGrantOption();
                if (cx.parse == ExecuteStatus.Obey && cx.db is Transaction tr)
                    tr.AccessObject(cx, true, priv, pob, grantees, opt);
            }
            else
            {
                var roles = ParseRoleNameList();
                Mustbe(Qlx.TO);
                var grantees = ParseGranteeList(new BList<PrivNames>(new PrivNames(Qlx.USAGE)));
                bool opt = ParseAdminOption();
                if (cx.parse == ExecuteStatus.Obey && cx.db is Transaction tr)
                    tr.AccessRole(cx, true, roles, grantees, opt);
            }
            return Executable.Empty;
        }
        /// <summary>
        /// ObjectName is used in GRANT and ALTER ROLE
		/// ObjectName = 	TABLE id
		/// 	|	DOMAIN id
		///     |	TYPE id
		///     |	Routine
		///     |	VIEW id 
        ///     |   ENTITY id .
        /// </summary>
        /// <param name="db">the connected database affected</param>
        /// <returns>the object that has been specified</returns>
		(DBObject, string) ParseObjectName()
        {
            Qlx kind = Qlx.TABLE;
            Match(Qlx.INSTANCE, Qlx.CONSTRUCTOR, Qlx.OVERRIDING, Qlx.VIEW, Qlx.TYPE,
                Qlx.PROCEDURE,Qlx.FUNCTION,Qlx.METHOD);
            if (tok != Qlx.Id || lxr.val.ToString() == "INDEX")
            {
                kind = tok;
                Next();
                if (kind == Qlx.INSTANCE || kind == Qlx.STATIC || kind == Qlx.OVERRIDING || kind == Qlx.CONSTRUCTOR)
                    Mustbe(Qlx.METHOD);
            }
            var n = lxr.val.ToString() ?? "?";
            Mustbe(Qlx.Id);
            DBObject? ob = null;
            switch (kind)
            {
                case Qlx.TABLE:
                case Qlx.DOMAIN:
                case Qlx.VIEW:
                case Qlx.ENTITY:
                case Qlx.TYPE:
                    ob = cx.GetObject(n) ??
                        throw new DBException("42135", n);
                    break;
                case Qlx.CONSTRUCTOR:
                case Qlx.FUNCTION:
                case Qlx.PROCEDURE:
                    {
                        var a = ParseSignature();
                        ob = cx.GetProcedure(LexDp(), n, a) ??
                            throw new DBException("42108", n);
                        break;
                    }
                case Qlx.INSTANCE:
                case Qlx.STATIC:
                case Qlx.OVERRIDING:
                case Qlx.METHOD:
                    {
                        var a = ParseSignature();
                        Mustbe(Qlx.FOR);
                        var tp = lxr.val.ToString();
                        Mustbe(Qlx.Id);
                        var oi = ((cx.role.dbobjects[tp] is long p) ? cx._Ob(p) : null)?.infos[cx.role.defpos] ??
                            throw new DBException("42119", tp);
                        ob = (DBObject?)oi.mem[oi.methodInfos[n]?[a] ?? -1L] ??
                            throw new DBException("42108", n);
                        break;
                    }
                case Qlx.TRIGGER:
                    {
                        Mustbe(Qlx.ON);
                        var tn = lxr.val.ToString();
                        Mustbe(Qlx.Id);
                        var tb = cx.GetObject(tn) as Table ?? throw new DBException("42135", tn);
                        for (var b = tb.triggers.First(); ob == null && b != null; b = b.Next())
                            for (var c = b.value().First(); ob == null && c != null; c = c.Next())
                                if (cx._Ob(c.key()) is Trigger tg && tg.name == n)
                                    ob = tg;
                        if (ob == null)
                            throw new DBException("42107", n);
                        break;
                    }
                case Qlx.DATABASE:
                    ob = SqlNull.Value;
                    break;
                default:
                    throw new DBException("42115", kind).Mix();
            }
            if (ob == null) throw new PEException("00083");
            return (cx.Add(ob), n);
        }
        /// <summary>
        /// used in ObjectName. 
        /// '('Type, {',' Type }')'
        /// </summary>
        /// <returns>the number of parameters</returns>
		CList<Domain> ParseSignature()
        {
            CList<Domain> fs = CList<Domain>.Empty;
            if (tok == Qlx.LPAREN)
            {
                Next();
                if (tok == Qlx.RPAREN)
                {
                    Next();
                    return CList<Domain>.Empty;
                }
                fs += ParseDataType();
                while (tok == Qlx.COMMA)
                {
                    Next();
                    fs += ParseDataType();
                }
                Mustbe(Qlx.RPAREN);
            }
            return fs;
        }
        /// <summary>
		/// ObjectPrivileges = ALL PRIVILEGES | Action { ',' Action } .
        /// </summary>
        /// <returns>The tree of privileges</returns>
		BList<PrivNames> ParsePrivileges()
        {
            var r = BList<PrivNames>.Empty;
            if (tok == Qlx.ALL)
            {
                Next();
                Mustbe(Qlx.PRIVILEGES);
                return r;
            }
            r += ParsePrivilege();
            while (tok == Qlx.COMMA)
            {
                Next();
                r += ParsePrivilege();
            }
            return r;
        }
        /// <summary>
		/// Action = 	SELECT [ '(' id { ',' id } ')' ]
		/// 	|	DELETE
		/// 	|	INSERT  [ '(' id { ',' id } ')' ]
		/// 	|	UPDATE  [ '(' id { ',' id } ')' ]
		/// 	|	REFERENCES  [ '(' id { ',' id } ')' ]
		/// 	|	USAGE
        /// 	|   TRIGGER
		/// 	|	EXECUTE 
        /// 	|   OWNER .
        /// </summary>
        /// <returns>A singleton privilege (tree of one item)</returns>
		PrivNames ParsePrivilege()
        {
            Match(Qlx.UPDATE,Qlx.REFERENCES, Qlx.USAGE, Qlx.TRIGGER, Qlx.EXECUTE, Qlx.OWNER);
            var r = new PrivNames(tok);
            Mustbe(Qlx.SELECT, Qlx.DELETE, Qlx.INSERT, Qlx.UPDATE,
                Qlx.REFERENCES, Qlx.USAGE, Qlx.TRIGGER, Qlx.EXECUTE, Qlx.OWNER);
            if ((r.priv == Qlx.UPDATE || r.priv == Qlx.REFERENCES || r.priv == Qlx.SELECT || r.priv == Qlx.INSERT) && tok == Qlx.LPAREN)
            {
                Next();
                r.cols += (lxr.val.ToString(), true);
                Mustbe(Qlx.Id);
                while (tok == Qlx.COMMA)
                {
                    Next();
                    r.cols += (lxr.val.ToString(), true);
                    Mustbe(Qlx.Id);
                }
                Mustbe(Qlx.RPAREN);
            }
            return r;
        }
        /// <summary>
		/// GranteeList = PUBLIC | Grantee { ',' Grantee } .
        /// </summary>
        /// <param name="priv">the tree of privieges to grant</param>
        /// <returns>the updated database objects</returns>
		BList<DBObject> ParseGranteeList(BList<PrivNames> priv)
        {
            var r = new BList<DBObject>(ParseGrantee(priv));
            while (tok == Qlx.COMMA)
            {
                Next();
                r += ParseGrantee(priv);
            }
            return r;
        }
        /// <summary>
        /// helper for non-reserved words
        /// </summary>
        /// <returns>if we match a method mode</returns>
        bool MethodModes()
        {
            return Match(Qlx.INSTANCE, Qlx.OVERRIDING, Qlx.CONSTRUCTOR);
        }
        internal Role? GetRole(string n)
        {
            var p = cx.db.roles[n];
            if (p == 0L)
                return null;
            return cx._Ob(p) as Role;
        }
        internal User? GetUser(string n)
        {
            var p = cx.db.users[n];
            if (p == 0L)
                return null;
            return cx._Ob(p) as User;
        }
        /// <summary>
		/// Grantee = 	[USER] id
		/// 	|	ROLE id . 
        /// </summary>
        /// <param name="priv">the tree of privileges</param>
        /// <returns>the updated grantee</returns>
		DBObject ParseGrantee(BList<PrivNames> priv)
        {
            Qlx kind = Qlx.USER;
            if (Match(Qlx.PUBLIC))
            {
                Next();
                return (Role?)cx._Ob(Database.Guest) ?? throw new PEException("PE2400");
            }
            if (Match(Qlx.USER))
                Next();
            else if (Match(Qlx.ROLE))
            {
                kind = Qlx.ROLE;
                Next();
            }
            var n = lxr.val.ToString();
            Mustbe(Qlx.Id);
            DBObject? ob;
            switch (kind)
            {
                case Qlx.USER:
                    {
                        ob = GetUser(n);
                        if ((ob == null || ob.defpos == -1) && cx.db is Transaction tr)
                            ob = cx.Add(new PUser(n, tr.nextPos, cx));
                        break;
                    }
                case Qlx.ROLE:
                    {
                        ob = GetRole(n) ?? throw new DBException("28102", n);
                        if (ob.defpos >= 0)
                        { // if not PUBLIC we need to have privilege to change the grantee role
                            var ri = ob.infos[cx.role.defpos];
                            if (ri == null || !ri.priv.HasFlag(Role.admin))
                                throw new DBException("42105").Add(Qlx.ADMIN);
                        }
                    }
                    break;
                default: throw new DBException("28101").Mix();
            }
            if (ob == SqlNull.Value && (priv == null || priv.Length != 1 || priv[0]?.priv != Qlx.OWNER))
                throw new DBException("28102", kind, n).Mix();
            if (ob == null)
                throw new PEException("PE2401");
            return cx.Add(ob);
        }
        /// <summary>
        /// [ WITH GRANT OPTION ] 
        /// </summary>
        /// <returns>whether WITH GRANT OPTION was specified</returns>
		bool ParseGrantOption()
        {
            if (tok == Qlx.WITH)
            {
                Next();
                Mustbe(Qlx.GRANT);
                Mustbe(Qlx.OPTION);
                return true;
            }
            return false;
        }
        /// <summary>
        /// [ WITH ADMIN OPTION ] 
        /// </summary>
        /// <returns>whether WITH ADMIN OPTION was specified</returns>
		bool ParseAdminOption()
        {
            if (tok == Qlx.WITH)
            {
                Next();
                Mustbe(Qlx.ADMIN);
                Mustbe(Qlx.OPTION);
                return true;
            }
            return false;
        }
        /// <summary>
        /// Role_id { ',' Role_id }
        /// </summary>
        /// <returns>The tree of Roles</returns>
		CList<string> ParseRoleNameList()
        {
            var r = CList<string>.Empty;
            if (tok == Qlx.Id)
            {
                r += lxr.val.ToString();
                Next();
                while (tok == Qlx.COMMA)
                {
                    Next();
                    r += lxr.val.ToString();
                    Mustbe(Qlx.Id);
                }
            }
            return r;
        }
        /// <summary>
		/// Revoke = 	REVOKE [GRANT OPTION FOR] Privileges FROM GranteeList
		/// 	|	REVOKE [ADMIN OPTION FOR] Role_id { ',' Role_id } FROM GranteeList .
        /// Privileges = ObjectPrivileges ON ObjectName .
        /// </summary>
        /// <returns>the executable</returns>
		Executable ParseRevoke()
        {
            var lp = lxr.start;
            Next();
            Qlx opt = ParseRevokeOption();
            if (tok == Qlx.Id)
            {
                var priv = ParseRoleNameList();
                Mustbe(Qlx.FROM);
                var grantees = ParseGranteeList(BList<PrivNames>.Empty);
                if (opt == Qlx.GRANT)
                    throw new DBException("42116").Mix();
                if (cx.db is Transaction tr)
                    tr.AccessRole(cx, false, priv, grantees, opt == Qlx.ADMIN);
            }
            else
            {
                if (opt == Qlx.ADMIN)
                    throw new DBException("42117").Mix();
                var priv = ParsePrivileges();
                Mustbe(Qlx.ON);
                var (ob, _) = ParseObjectName();
                Mustbe(Qlx.FROM);
                var grantees = ParseGranteeList(priv);
                if (cx.db is Transaction tr)
                    tr.AccessObject(cx, false, priv, ob.defpos, grantees, (opt == Qlx.GRANT));
            }
            return Executable.Empty;
        }
        /// <summary>
        /// [GRANT OPTION FOR] | [ADMIN OPTION FOR]
        /// </summary>
        /// <returns>GRANT or ADMIN or NONE</returns>
		Qlx ParseRevokeOption()
        {
            Qlx r = Qlx.NONE;
            if (Match(Qlx.GRANT, Qlx.ADMIN))
            {
                r = tok;
                Next();
                Mustbe(Qlx.OPTION);
                Mustbe(Qlx.FOR);
            }
            return r;
        }
        /// <summary>
		/// Call = 		CALL Procedure_id '(' [  TypedValue { ','  TypedValue } ] ')' 
		/// 	|	MethodCall .
        /// </summary>
        /// <param name="ob">The target object of the method call if any</param>
        /// <returns>the Executable valueType of the parse</returns>
		Executable ParseCallStatement(BTree<long, object> m)
        {
            var lp = lxr.start;
            Next();
            Executable e = ParseProcedureCall(m);
            cx.Add(e);
            return e;
        }
        /// <summary>
		/// Create =	CREATE ROLE id [string]
		/// |	CREATE DOMAIN id [AS] DomainDefinition {Metadata}
		/// |	CREATE FUNCTION id '(' Parameters ')' RETURNS Type Body 
        /// | CREATE [OR REPLACE] [PROPERTY] GRAPH [IF NOT EXISTS] GraphDetails 
        /// | CREATE [OR REPLACE] [PROPERTY] GRAPH TYPE [IF NOT EXISTS] GraphTypeDetails
        /// |   CREATE ORDERING FOR id Order
		/// |	CREATE PROCEDURE id '(' Parameters ')' Body
		/// |	CREATE Method Body
        /// | CREATE SCHEMA [IF NOT EXISTS] Path_Value id
		/// |	CREATE TABLE id TableContents [UriType] {Metadata}
		/// |	CREATE TRIGGER id (BEFORE|AFTER) Event ON id [ RefObj ] Trigger
		/// |	CREATE [NODE|EDGE] TYPE id [UNDER id] AS Representation [ Method {',' Method} ] {Metadata}
		/// |	CREATE ViewDefinition 
        /// |   CREATE XMLNAMESPACES NamespaceList
        /// |   CREATE (Node) {-[Edge]->(Node)|<-[Edge]-(Node)}
        /// </summary>
        /// <returns>A tree of Executable references</returns>
        Executable ParseCreateClause(bool parm = false)
        {
            var lp = lxr.start;
            Executable? r = null;
            if (cx.role is Role dr
                && dr.priv.HasFlag(Grant.Privilege.AdminRole) != true
                && dr.defpos != -502)
                throw new DBException("42105").Add(Qlx.ROLE);
            Next();
            MethodModes();
            if (Match(Qlx.ORDERING))
                ParseCreateOrdering();
            else if (Match(Qlx.PROCEDURE, Qlx.FUNCTION))
            {
                bool func = tok == Qlx.FUNCTION;
                Next();
                ParseProcedureClause(func, Qlx.CREATE);
            }
            else if (Match(Qlx.OVERRIDING, Qlx.INSTANCE, Qlx.STATIC, Qlx.CONSTRUCTOR, Qlx.METHOD))
                ParseMethodDefinition();
            else if (Match(Qlx.TABLE, Qlx.TEMPORARY))
            {
                if (tok == Qlx.TEMPORARY)
                {
                    Role au = GetRole("Temp") ?? throw new DBException("3D001", "Temp").Mix();
                    cx = new Context(cx, au, cx.db.user ?? throw new DBException("42105").Add(Qlx.TEMPORARY));
                    Next();
                }
                Mustbe(Qlx.TABLE);
                r = ParseCreateTable(lp);
            }
            else if (Match(Qlx.TRIGGER))
            {
                Next();
                ParseTriggerDefClause();
            }
            else if (Match(Qlx.DOMAIN))
            {
                Next();
                ParseDomainDefinition(BTree<long, object>.Empty);
            }
            else if (Match(Qlx.NODE,Qlx.EDGE,Qlx.TYPE))
            {
                var ne = tok;
                if (ne == Qlx.NODE || ne == Qlx.EDGE)
                    Next();
                Mustbe(Qlx.TYPE);
                ParseTypeClause(new BTree<long,object>(Domain.Kind,ne));
            }
            else if (Match(Qlx.ROLE))
            {
                Next();
                var id = lxr.val.ToString();
                Mustbe(Qlx.Id);
                TypedValue o = new TChar("");
                if (Match(Qlx.CHARLITERAL))
                {
                    o = lxr.val;
                    Next();
                }
                if (cx.parse == ExecuteStatus.Obey && cx.db is Transaction tr)
                    cx.Add(new PRole(id, o.ToString(), tr.nextPos, cx));
            }
            else if (Match(Qlx.VIEW))
                ParseViewDefinition(BTree<long,object>.Empty);
            else if (tok == Qlx.OR)
            {
                Next();
                Mustbe(Qlx.REPLACE);
                return ParseCreateClause(true);
            }
            else if (Match(Qlx.PROPERTY))
                return ParseCreateClause(parm);
            else if (Match(Qlx.GRAPH))
            {
                Next();
                if (Match(Qlx.TYPE))
                {
                    Next();
                    ParseCreateGraphType(parm);
                }
                else
                    ParseCreateGraph(parm);
            }
            else if (Match(Qlx.IF))
            {
                Next();
                Mustbe(Qlx.NOT);
                Mustbe(Qlx.EXISTS);
                ParseCreateClause(true);
            }
            else if (tok == Qlx.SCHEMA)
            {
                Next();
                ParseCreateSchema(parm);
            }
            else if (tok == Qlx.LPAREN)
                r = ParseInsertGraph();
            for (var b = cx.metaPending.First(); b != null; b = b.Next())
                if (cx._Ob(b.key()) is DBObject tg)
                    for (var c = b.value().First(); c != null; c = c.Next())
                        for (var d = c.value().First(); d != null; d = d.Next())
                        {
                            var m = d.value();
                            (cx,tg) = tg.Add(cx, m); 
                            cx.db += tg;
                        }
            //         else throw new DBException("42107", b.key());
            cx.metaPending = CTree<long, CTree<long, CTree<string, TMetadata>>>.Empty;
            return r??Executable.Empty;
        }

        static (string,string) Schema(string iri)
        {
            var ix = iri.LastIndexOf('/');
            if (ix < 0)
                return (".", iri);
            return (iri[..ix],iri[(ix + 1)..]);
        }
        void ParseCreateSchema(bool ifnotexists = false)
        {
            var cr = ParseCatalogReference();
            if (cr is null || cr == "")
                throw new DBException("42000").Add(Qlx.CREATE_SCHEMA_STATEMENT,new TChar(cr??"??"));
            if (cx.role.catalog.Contains(cr))
            {
                if (!ifnotexists)
                    throw new DBException("42104",cr.ToString()).Add(Qlx.CREATE_SCHEMA_STATEMENT, new TChar(cr ?? "??"));
            } else  if (cx.parse == ExecuteStatus.Obey)
                cx.Add(new PSchema(cx.db.nextPos, cr, cx.db));
        }
        void ParseCreateGraph(bool replace = false)
        {
            bool ifnotexists = tok == Qlx.IF;
            if (ifnotexists) { Next(); Mustbe(Qlx.NOT); Mustbe(Qlx.EXISTS); }
            var cr = ParseCatalogReference();
            var (sd,nm) = Schema(cr);
            if (((sd==".")?Level5.TSchema.Empty:cx.role.catalog[sd]) is not TSchema sc 
                || nm is null || nm == "")
                throw new DBException("42000", nm ?? "??").Add(Qlx.CREATE_GRAPH_STATEMENT, new TChar(nm ?? "??"));
            if (cx.role.catalog.Contains(cr.ToString()))
            {
                if (ifnotexists)
                    return;
                if (!replace)
                    throw new DBException("42104",cr.ToString());
            }
            var gr = cx.role.catalog[nm] as TTypeSpec;
            if (gr is not null)
            {
                if (ifnotexists)
                    return;
                if (!replace)
                    throw new DBException("42104", cr.ToString());
            }
            var ts = CTree<string, long>.Empty;
            var ns = CTree<long, TNode>.Empty;
            if (Match(Qlx.DOUBLECOLON, Qlx.TYPED))
                Next();
            if (tok==Qlx.ANY)
            {
                Next();
                if (Match(Qlx.PROPERTY)) Next();
                if (Match(Qlx.GRAPH)) Next();
            }
            else if (tok==Qlx.Id)
            {
                var id = new Ident(this);
                Mustbe(Qlx.Id);
                if (cx.role.catalog[id.ident] is not TTypeSpec g)
                    throw new DBException("42107", id.ident);
            } else
            {
                if (Match(Qlx.PROPERTY))
                    Next();
                if (Match(Qlx.GRAPH))
                    Next();
                if (Match(Qlx.LBRACE))
                {
                    Next();
                    var t = cx.db.objects[ParseElementTypeSpec(ts)] as Table ?? throw new DBException("42000");
                    ts += (t.NameFor(cx), t.defpos);
                    while (tok == Qlx.COMMA)
                    {
                        Next();
                        t = cx.db.objects[ParseElementTypeSpec(ts)] as Table ?? throw new DBException("42000");
                        ts += (t.NameFor(cx), t.defpos);
                    }
                    Mustbe(Qlx.RBRACE);
                }
            }
            if (tok == Qlx.AS && lxr.ch!='/' && lxr.ch!='.') // catref
            {
                Next(); Mustbe(Qlx.COPY); Next(); Mustbe(Qlx.OF);
                var cs = ParseInsertGraph();
            }
            var dp = cx.db.nextPos;
            if (cx.parse == ExecuteStatus.Obey)
                cx.Add(new PGraphType(cx.db.nextPos, cr,ts, cx));
            if (Match(Qlx.LIKE))
                Next();
            if (cr!=null && cx.parse==ExecuteStatus.Obey && StartStatement())
            {
                cx.result = null;
                cx.graph = null;
                var nc = ParseStatement(BTree<long,object>.Empty)._Obey(cx);
                if (nc.result is RowSet rs)
                {
                    cx.graph = rs.MakeGraph(cx);
                    var ro = cx.role + (Role.Catalog,cx.role.catalog+ (cr, cx.graph));
                    cx.db += ro;
                }
            }
        }
        void ParseCreateGraphType(bool replace = false)
        {
            bool ifnotexists = tok == Qlx.IF;
            if (ifnotexists) { Next(); Mustbe(Qlx.NOT); Mustbe(Qlx.EXISTS); }
            var cr = ParseCatalogReference();
            var (pr, nm) = Schema(cr);
            if (cx.role.catalog[pr] is not TSchema sc || nm is null || nm == "")
                throw new DBException("42107","Schema");
            var gt = sc.graphTypes[nm] as TGraphType;
            var ts = CTree<string, long>.Empty;
            if (gt is not null)
            {
                if (ifnotexists)
                    return;
                if (!replace)
                    throw new DBException("42104", cr.ToString());
            }
            if (tok == Qlx.AS && lxr.ch != '/' && lxr.ch != '.') // catref)
                Next();
            if (tok == Qlx.COPY)
            {
                Next(); Mustbe(Qlx.OF);
                var id = new Ident(this);
                var og = cx.role.catalog[id.ident] as TTypeSpec
                    ?? throw new DBException("42107", id.ident);
            }
            else if (tok == Qlx.LIKE)
            {
                var op = cx.parse;
                var cs = (GraphInsertStatement)ParseInsertGraph();
                cs._Obey(cx);
                ts = cs.GraphTypes(cx);
                cx.parse = op;
            }
            else if (Match(Qlx.ANY))
                Next();
            else
                ts = ParseNestedGraphTypeSpecification(ts);
            if (cx.parse == ExecuteStatus.Obey)
                cx.Add(new PGraphType(cx.db.nextPos, cr.ToString(), ts, cx));
        }
        CTree<string,long> ParseNestedGraphTypeSpecification(CTree<string,long> ts)
        {
            Mustbe(Qlx.LBRACE);
            var dp = ParseElementTypeSpec(ts);
            var t = cx.obs[dp] as Table ?? throw new DBException("42000");
            ts += (t.NameFor(cx),t.defpos);
            while (tok == Qlx.COMMA)
            {
                Next();
                dp = ParseElementTypeSpec(ts);
                t = cx.obs[dp] as Table ?? throw new DBException("42000");
                ts += (t.NameFor(cx), t.defpos);
            }
            Mustbe(Qlx.RBRACE);
            return ts;
        }
        CTree<Qlx, TypedValue> SpecWord(CTree<Qlx,TypedValue> wds, params Qlx[] tks)
        {
            foreach (var b in tks)
                if (Match(b))
                {
                    wds += (b, TBool.True);
                    Next();
                    break;
                }
            return wds;
        }
        /// <summary>
        /// We are parsing left to right and this is tricky for the ElementTypeSpecification syntax! All of
        /// the helpful keywords are optional (although subject to complex restrictions),
        /// so they only serve to make the code here more confusing.
        /// We also allow alternative node type references and multiplicity metadata.
        /// ElementTypeSpecification = 
        ///   [(NODE|VERTEX) [TYPE] id] ElementDetails 
        /// | [(DIRECTED | UNDIRECTED) (EDGE|RELATIONSHIP) [TYPE] id] ( ElementDetails ) ArcType ( ElementDetails )
        /// | (DIRECTED | UNDIRECTED) (EDGE|RELATIONSHIP) [TYPE] ElementDetails CONNECTING EndPointPhrase
        /// ArcType =
        ///   ARROWBASE ElementDetails ARROW 
        /// | RARROW ElementDetails RARROWBASE
        /// | ARROWBASETILDE ElementDetails RBRACKTILDE
        /// | ARROWTILDE ElementDetails RARROWTILDE  (Editors note 35)
        /// EndpointPhrase = LPAREN Refs (RARROW|TILDE|ARROW|TO) Refs RPAREN
        /// At * we must have one of LABEL, LABELS, CONNECTING, COLON, DOUBLEARROW, IMPLIES, 
        ///    LBRACE, AS, COMMA, RBRACE
        /// At £ we must have one of CONNECTING, ARROWBASE, RARROW, ARROWBASETILDE, AS, COMMA, RBRACE
        /// At the end we must have COMMA or RBRACE and a node or edge type.
        /// There are many syntax rules in 18.2 and 18.3 which limit the optionality of these tokens.
        /// </summary>
        /// <param name="ts">Element types already declared</param>
        /// <returns>The defpos of the newly defined (possibly unnamed) element type</returns>
        /// <exception cref="DBException"></exception>
        long ParseElementTypeSpec(CTree<string, long> ts)
        {
            var ab = tok;
            Table? r = null;
            var wds = CTree<Qlx, TypedValue>.Empty; // accumulate metadata
            var lp = LexLp();
            var lv = lxr.val;
            wds = SpecWord(wds, Qlx.NODE, Qlx.VERTEX);
            wds = SpecWord(wds, Qlx.DIRECTED, Qlx.UNDIRECTED);
            wds = SpecWord(wds, Qlx.EDGE, Qlx.RELATIONSHIP);
            wds = SpecWord(wds, Qlx.TYPE);
            var id = new Ident(this);
            var al = id;
            var nst = cx.db.nextStmt;
            if (tok == Qlx.Id)
            {
                id = new Ident(this); // <node type name>
                id = new Ident(id.ident, cx.db.nextPos); // make id into a new physical reference
                cx.dnames += id;
                wds += (tok, new TIdent(id));
                Next();
            }
            var tps = BList<(Ident, Domain)>.Empty; // the new node type properties
            /// expecting ElementDetails CONNECTING LPAREN Refs (RARROW|TILDE|ARROW|TO) Refs RPAREN
            /// Refs = Ref {'|' Ref}
            /// Ref = id {Metadata}
            var eg = Match(Qlx.CONNECTING, Qlx.ARROWBASE, Qlx.RARROW, Qlx.ARROWBASETILDE); // is this needed?
            if (tok == Qlx.Id)
            {
                al = new Ident(this); // <node type alias>
                cx.dnames += al;
                wds += (Qlx.AS, new TIdent(al));
                Next();
            }
            if (id.ident == "")
                id = al;
            Table td = (wds.Contains(Qlx.EDGE) || wds.Contains(Qlx.RELATIONSHIP)) ? Domain.EdgeType : Domain.NodeType;
            td = CreateElementType(id, td, wds);
            var (dm, fa, ps) = ElementDetails(id, td, wds);
            var nd = new Ident(dm.name, dm.defpos);
            cx.dnames += id;
            id = nd;
            var fk = tok;
            eg = eg || Match(Qlx.CONNECTING, Qlx.ARROWBASE, Qlx.RARROW, Qlx.ARROWBASETILDE);
            var kind = (wds.Contains(Qlx.DIRECTED) || wds.Contains(Qlx.UNDIRECTED)
     || wds.Contains(Qlx.EDGE) || wds.Contains(Qlx.RELATIONSHIP)
     || eg) ? Qlx.EDGETYPE
: Qlx.NODETYPE;
            var ms = "";
            var md = TMetadata.Empty;
            if (kind == Qlx.EDGETYPE)
            {
                al = new Ident(this);
                if (Match(Qlx.Id))
                {
                    cx.dnames += (al.ident, (lp, al.uid));
                    Next();
                }
                if (eg)
                {
                    var fi = new Ident(this);
                    var ix = cx.dnames[fi.ident].Item2;
                    (ms, md) = ParseMetadata(Qlx.EDGETYPE, BTree<long, object>.Empty);
                }
            }
            if (wds.Contains(Qlx.NODE))
            {
                ms += " NODE";
                md += (Qlx.NODETYPE, TBool.True);
            }
            if (StartMetadata(Qlx.TYPE))
            {
                var (s, m) = ParseMetadata(Qlx.TYPE, BTree<long, object>.Empty);
                if (r != null && m != null)
                    cx.Add(new PMetadata(id.ident, -1, r, s, m, nst, cx.db.nextPos, cx));
                ms += s; 
                if (m!=null)
                    md += m;
            }
            (cx, var o) = dm.Add(cx, md);
            dm = (Domain)o;
            return dm.defpos;
        }
        Table CreateElementType(Ident id, Domain dm, CTree<Qlx, TypedValue> wds)
        {
            var existing = cx._Ob(cx.role.dbobjects[id.ident]);
            if (existing is Table ext)
                return ext;
            var un = dm.super ?? CTree<Domain, bool>.Empty; // relevant node types
            NodeType? ut = null;
            if (wds.Contains(Qlx.NODE)) // It is a new node tye
            {
                var tp = new PNodeType(id.ident, (NodeType)Domain.NodeType.Relocate(id.uid), un, -1L, cx.db.nextPos, cx);
                ut = (NodeType)(cx.Add(tp) ?? throw new DBException("42105"));
            }
            else if (wds.Contains(Qlx.EDGE))
            {
                var up = new PEdgeType(id.ident, (EdgeType)Domain.EdgeType.Relocate(id.uid), un, -1L, cx.db.nextPos, cx);
                ut = (EdgeType)(cx.Add(up) ?? throw new DBException("42105"));
            }
            else throw new DBException("42000");
            return (Table)cx.Add(ut);
        }
        /// <summary>
        /// When this is called id is the current Lexer Ident
        /// </summary>
        /// <param name="id"></param>
        /// <param name="xp"></param>
        /// <returns></returns>
        (Domain, BList<(Ident, TMetadata)>, BList<(Ident, Domain)>) ElementDetails(Ident id, Table xp, CTree<Qlx,TypedValue> wds)
        {
            var la = new BList<(Ident, TMetadata)>((id, TMetadata.Empty));
            var ix = cx.dnames[id.ident].Item2;
            while (Match(Qlx.VBAR))
            {
                Next();
                var ia = new Ident(this);
                Mustbe(Qlx.Id);
                la += (ia, TMetadata.Empty + ParseMetadata(Qlx.TYPE, BTree<long, object>.Empty).Item2);
            }
            QlValue le = new SqlLiteral(id.uid, new TTypeSpec(xp.name,xp));
            Domain ld = Domain.TypeSpec;
            var ms = "";
            var md = TMetadata.Empty;
            var m = BTree<long, object>.Empty;
            var ps = BList<(Ident, Domain)>.Empty;
            if (Match(Qlx.LBRACE))
            {
                Next();
                for (; ; )
                {
                    var nst = cx.db.nextStmt;
                    var pn = new Ident(this);
                    var type = Domain.Null;
                    var dom = Domain.Null;
                    if (Match(Qlx.COLUMN))
                        Next();
                    var colname = new Ident(this);
                    var lp = colname.uid;
                    Mustbe(Qlx.Id);
                    if (Match(Qlx.COLON, Qlx.DOUBLECOLON, Qlx.TYPED)) // allow colon because of JSON option
                        Next();
                    Match(Qlx.NUMERIC); // backward compatibility: GQL does not know about NUMERIC
                    if (StartDataType())
                        type = ParseDataType();
                    else if (tok == Qlx.Id)
                    {
                        var op = cx.db.role.dbobjects[new Ident(this).ident];
                        type = cx._Ob(op) as Domain
                            ?? throw new DBException("42119", lxr.val.ToString());
                        Next();
                    }
                    dom = type;
                    if (Match(Qlx.ARRAY, Qlx.SET, Qlx.MULTISET, Qlx.LIST))
                    {
                        dom = (Domain)cx.Add(new Domain(cx.GetUid(), tok, type));
                        cx.Add(dom);
                        Next();
                    }
                    StartMetadata(Qlx.COLUMN);
                    var tr = cx.db as Transaction ?? throw new DBException("2F003");
                    if (dom == null)
                        throw new DBException("42120", colname.ident);
                    var dm = m + (TableColumn._Table, xp.defpos) +
                        (DBObject._Domain, dom) + (DBObject.Defpos, tr.nextPos);
                    var tc = (TableColumn)cx.Add(new TableColumn(cx.NewObject(), dm));
                    xp += (Domain.Representation, xp.representation + (tc.defpos, dom));
                    var (s, tm) = ParseMetadata(Qlx.COLUMN, dm);
                    var pc = new PColumn3(xp, colname.ident, dom, s, md, nst, tr.nextPos, cx);
                    xp = (Table)(cx.Add(pc) ?? throw new DBException("42105"));
                    tc = (TableColumn)(cx._Ob(pc.defpos) ?? throw new PEException("PE50100"));
                    tr = cx.db as Transaction ?? throw new DBException("2F003"); 
                    (s, tm) = ParseMetadata(Qlx.TABLE, dm+(DBObject.Defpos, tc.defpos));
                    ms += s; md += tm;
                    xp = (Table?)cx.obs[xp.defpos] ?? xp;
                    ps += (pn, dom);
                    if (Match(Qlx.COMMA))
                        Next();
                    else break;
                }
                Mustbe(Qlx.RBRACE);
            }
            if (StartMetadata(Qlx.TABLE))
            {
                var (s, tm) = ParseMetadata(Qlx.TABLE, m+(TableColumn._Table, xp.defpos));
                ms += s; md += tm;
            }
            xp = cx._Ob(xp.defpos) as Table ?? throw new DBException("42105");
            (cx,var o) = xp.Add(cx, md);
            xp = (Table)o;
            cx.db += xp;
            return (xp, la, ps);
        }
        internal string ParseCatalogReference()
        {
            lxr.cat = true;
            lxr.Rescan();
            Next();
            var s = lxr.val.ToString();
            lxr.cat = false;
            Next();
            return s;
        }
        internal CList<long> ParseBindingVariableDefinitions(BTree<long,object> m)
        {
            var r = CList<long>.Empty;
            while (Match(Qlx.BINDING, Qlx.GRAPH, Qlx.TABLE, Qlx.VALUE))
            {
                var lp = LexDp();
                if (Match(Qlx.BINDING))
                {
                    Next();
                    Match(Qlx.BINDING, Qlx.GRAPH, Qlx.TABLE, Qlx.VALUE);
                }
                var tp = tok;
                Mustbe(Qlx.GRAPH, Qlx.TABLE, Qlx.VALUE);
                var id = new Ident(this);
                Mustbe(Qlx.Id);
                switch (tp)
                {
                    case Qlx.GRAPH:
                        if (Match(Qlx.DOUBLECOLON, Qlx.TYPED, Qlx.ANY, Qlx.BINDING, Qlx.GRAPH))
                        {
                            var ts = CTree<string, long>.Empty;
                            if (Match(Qlx.DOUBLECOLON, Qlx.TYPED))
                                Next();
                            if (tok == Qlx.ANY)
                            {
                                Next();
                                if (tok == Qlx.BINDING)
                                    Next();
                                Mustbe(Qlx.GRAPH);
                            }
                            else
                            {
                                if (tok == Qlx.BINDING)
                                    Next();
                                Mustbe(Qlx.GRAPH);
                                ts = ParseNestedGraphTypeSpecification(ts);
                            }
                            if (tok == Qlx.NOT)
                            {
                                Next();
                                Mustbe(Qlx.NULL);
                            }
            /*                var gt = new TGraphType(id.uid, new BTree<long, object>(Domain.Constraints, ts));
                            gt += (ObInfo.Name, id.ident);
                            cx.Add(gt); */
                            r += lp;
                        }
                        Mustbe(Qlx.EQL);
                        ParseSqlValue(m +(DBObject._Domain,Domain.GraphSpec));
                        break;
                    case Qlx.TABLE:
                        if (Match(Qlx.DOUBLECOLON, Qlx.TYPED, Qlx.BINDING, Qlx.TABLE))
                        {
                            var ts = CTree<string, long>.Empty;
                            if (Match(Qlx.DOUBLECOLON, Qlx.TYPED))
                                Next();
                            if (tok == Qlx.ANY)
                            {
                                Next();
                                if (Match(Qlx.BINDING))
                                    Next();
                                Mustbe(Qlx.GRAPH);
                            }
                            else
                            {
                                if (Match(Qlx.BINDING))
                                    Next();
                                Mustbe(Qlx.GRAPH);
                                ParseNestedGraphTypeSpecification(ts);
                            }
                            if (tok == Qlx.NOT)
                            {
                                Next();
                                Mustbe(Qlx.NULL);
                            }
                            Mustbe(Qlx.EQL);
                            var gs = ParseSqlValue(m+(DBObject._Domain, Domain.GraphSpec));
                            gs += (ObInfo.Name, id.ident);
                            cx.Add(gs);
                            r += gs.defpos;
                        }
                        break;
                    case Qlx.VALUE:
                        {
                            var dt = Domain.Content;
                            if (Match(Qlx.DOUBLECOLON, Qlx.TYPED)|| StartDataType())
                            {
                                if (Match(Qlx.DOUBLECOLON, Qlx.TYPED))
                                    Next();
                                dt = ParseDataType();
                            }
                            if (tok == Qlx.NOT)
                            {
                                Next();
                                Mustbe(Qlx.NULL);
                            }
                            Mustbe(Qlx.EQL);
                            var sv = ParseSqlValue(m+(DBObject._Domain,dt));
                            sv += (ObInfo.Name, id.ident);
                            cx.Add(sv);
                            r += sv.defpos;
                        }
                        break;
                }
            }
            return r;
        }
        /// <summary>
        /// Create: CREATE Graph {',' Graph } [THEN Statements END].
        /// A graph fragment results in the addition of at least one Record
        /// in a node type: the node type definition comprising a tble and UDT may 
        /// be created and/or altered on the fly, and may extend to further edge and edge types.
        /// The given input is a sequence of clauses that contain graph expressions
        /// with internal and external references to existing and new nodes, edges and their types.
        /// Values are not always constants either, so the graph expressions must be
        /// SqlValueGraph rather than TGraphs.
        /// This routine 
        /// 1. constructs a tree of SqlValueGraphs corresponding to the given input, 
        /// with their internal and external references. Many of the node and edge references
        /// will be unbound at this stage because some types may be new or to be modified, and
        /// expressions have not been evaluated.
        /// 2. analyses the referenced types and expressions for consistency. (recursive, semi-interactive)
        /// 3. generates Physicals to update the set of types.
        /// 4. evaluates the SqlValueGraphs to generate Records and Updates (recursive)
        ///    Binds the (uncomitted) nodes
        /// 5. adds the Graph and Node->Edge associations to the database
        /// </summary>
        internal Executable ParseInsertGraph()
        {
            var op = cx.parsingGQL;
            cx.parsingGQL = Context.ParsingGQL.Insert;
            if (cx.result is RowSet rs)
                for (var b = rs.First(); b != null; b = b.Next())
                    if (b.value() is long p && cx.NameFor(p) is string s
                        && !cx.names.Contains(s))
                        cx.names += (s, (LexLp(), p));
            var sch = false;
            if (Match(Qlx.SCHEMA))
            {
                sch = true; 
                Next();
                if (tok == Qlx.DIVIDE)
                    ParseCreateSchema();
            }
            // New nodes without Id keys should be assigned cx.db.nextPos.ToString(), and this is fixed
            // on Commit, see Record(Record,Writer): the NodeOrEdge flag is added in Record()
            var ge = ParseInsertGraphList(sch);
            var st = Executable.Empty;
            cx.parsingGQL = op;
            var cs = (GraphInsertStatement)cx.Add(new GraphInsertStatement(cx.GetUid(), sch, ge, st));
            return cs;
        }
        /// <summary>
        /// PathPattern:  [id'='] [PathPatternPrefix] MatchPattern {'|' MatchPattern}.
        /// PathPatternPrefix: [TRAIL|ACYCLIC|SIMPLE][SHORTEST|LONGEST|ALL|ANY].
        /// </summary>
        /// <returns></returns>
        (CTree<long, TGParam>, CList<long>) ParseGraphPattern(BTree<long, object> m)
        {
            // Step M10
            var svgs = CList<long>.Empty;
            var tgs = CTree<long, TGParam>.Empty;
            var nps = 0; // NumPaths
            Ident? pi = null; // Path identifier
            while (Match(Qlx.LPAREN, Qlx.USING, Qlx.TRAIL, Qlx.ACYCLIC, Qlx.SIMPLE,
                Qlx.LONGEST, Qlx.SHORTEST, Qlx.ALL, Qlx.ANY))
            {
                // state M11
                var dp = cx.GetUid();
                var alts = CList<long>.Empty;
                var mo = Qlx.NONE;
                var sh = Qlx.NONE;
                if (tok != Qlx.LPAREN)
                {
                    if (Match(Qlx.TRAIL, Qlx.ACYCLIC, Qlx.SIMPLE))
                    {
                        mo = tok;
                        Next();
                    }
                    if (Match(Qlx.SHORTEST, Qlx.LONGEST, Qlx.ALL, Qlx.ANY))
                    {
                        sh = tok;
                        cx.inclusionMode = sh;
                        if (Match(Qlx.ANY))
                            mo = tok;
                        Next();
                        if (sh != Qlx.ALL && Match(Qlx.INTEGERLITERAL))
                        {
                            nps = lxr.val.ToInt() ?? 0;
                            Next();
                        }
                    }
                    pi = new Ident(this);
                    if (tok == Qlx.Id)
                    {
                        Next();
                        cx.names += pi;
                        if (lxr.tgs[pi.uid] is TGParam gp)
                        {
                            gp = new TGParam(pi.uid, gp.value, Domain.PathType, TGParam.Type.Path, dp);
                            lxr.tgs += (pi.uid, gp);
                            var qi = cx.Add(new QlValue(pi, new BList<Ident>(pi), cx, Domain.PathType));
                            cx.Add(pi.ident, pi.lp, qi);
                            cx.bindings += (pi.uid, qi.domain);
                            tgs = lxr.tgs;
                        }
                        Mustbe(Qlx.EQL);
                    }
                }
                else if (Match(Qlx.LPAREN))
                    pi = new Ident(this);
                // state M12
                (tgs, var s) = ParseMatchPattern(dp, pi, tgs, m);
                // state M13
                alts += cx.Add(new MatchPattern(dp, cx, mo, sh, nps, s, pi?.uid ?? -1L)).defpos;
                // state M14
                while (tok == Qlx.VBAR)
                {
                    Next();
                    // state M15
                    dp = cx.GetUid();
                    (tgs, s) = ParseMatchPattern(dp, pi, tgs, m);
                    // state M16
                    var ns = BTree<string, TGParam>.Empty;
                    alts += cx.Add(new MatchPattern(dp, cx, mo, sh, nps, s, pi?.uid ?? -1L)).defpos;
                    // goto state M14
                }
                // state M17
                svgs += cx.Add(new GqlMatch(cx, alts)).defpos;
                if (tok == Qlx.COMMA)
                    Next();
                // goto state M11
                else break;
            }
            // state M18
            // we now can define pi properly.
            if (pi != null)
            {
                var pt = CTree<int,long>.Empty;
                var pn = Names.Empty;
                var ps = CTree<long, Domain>.Empty;
                for (var b = tgs.First(); b != null; b = b.Next())
                    if (b.value() is TGParam p && p.uid > pi.uid
                        && cx.obs[p.uid] is GqlNode gn && gn.name !=null)
                    {
                        if (gn is GqlReference)
                            continue;
                        pt += ((int)pt.Count, b.key());
                        pn += (gn.name, (0L,b.key()));
                        var cd = gn.domain;
                        if (p.type.HasFlag(TGParam.Type.Group))
                            cd = new Domain(-1L, Qlx.ARRAY, cd);
                        ps += (b.key(), cd);
                    }
                if (cx.obs[pi.uid] is QlValue gp)
                    cx.Add(gp + (DBObject._Domain, new Domain(cx.GetUid(), cx, Qlx.PATH, ps, pt))
                        + (ObInfo._Names,pn));
            }
            return (tgs, svgs);
        }
        // we have just passed '(' or ',' in
        // Truncation = TRUNCATING '('TruncationSpec{',' TruncationSpec} ')'.
        // we are starting on 
        // TruncationSpec = [EdgeType_id]['(']Value[')']'=' int .
        BTree<long, (long, long)> ParseTruncation(BTree<long,object> m)
        {
            var r = BTree<long, (long, long)>.Empty;
            // state M2
            while (true)
            {
                // state M3
                var k = Domain.TypeSpec.defpos;
                Domain? et = null;
                if (tok == Qlx.Id)
                {
                    var ei = lxr.val.ToString();
                    Next();
                    et = cx._Ob(cx.role.dbobjects[ei]) as Domain
                        ?? throw new DBException("42161", Qlx.EDGETYPE);
                    cx.AddDefs(LexLp(),et);
                    k = et.defpos;
                }
                // state M4
                var pa = Match(Qlx.LPAREN);
                if (pa)
                    Next();
                var ot = cx.Add(ParseSqlValue(m+(DBObject._Domain,Domain.Char))).defpos;
                if (pa)
                    Mustbe(Qlx.RPAREN);
                // state M7
                Mustbe(Qlx.EQL);
                var lm = cx.Add(ParseSqlValue(m+(DBObject._Domain,Domain.Int))).defpos;
                if (et?.kind == Qlx.UNION)
                    for (var b = et.operands.First(); b != null; b = b.Next())
                        r += (b.key().defpos, (lm, ot));
                else
                    r += (k, (lm, ot));
                if (tok == Qlx.COMMA)
                    Next();
                else
                    break;
                // state M8: goto state M3
            }
            Mustbe(Qlx.RPAREN);
            // state M9
            return r;
        }
        /// <summary>
        /// 
        /// </summary>
        /// <param name="sch"></param>
        /// <returns></returns>
        BList<ObTree> ParseInsertGraphList(bool sch)
        {
            var svgs = BList<ObTree>.Empty;
            // the current token is LPAREN
            while (Match(Qlx.LBRACE,Qlx.LPAREN,Qlx.LBRACK)) // LBRACE can happen here if immediately followed by (
            {
                svgs += ParseInsertGraphStep(sch);
                if (tok == Qlx.COMMA)
                    Next();
            };
            return svgs;
        }
        ObTree ParseInsertGraphStep(bool sch)
        {
            var svg = ObTree.Empty;
            for (; ; )
            {
                // the current token is LPAREN or LBRACK (or LBRACE immediately followed by LPAREN)
                (var n, svg) = ParseInsertGraphItem(svg, sch);
                while (Match(Qlx.RARROW,Qlx.ARROWBASE,Qlx.ARROWBASETILDE,Qlx.ARROWL,Qlx.ARROWR))
                    (n, svg) = ParseInsertGraphItem(svg, sch, n);
                if (Match(Qlx.AMPERSAND))
                    Next();
                else
                    break;
            }
            return svg;
        }
        // state M19
        // This will give us a pattern of SqlNodes svg and will update tgs and cx.defs (including pi)
        (CTree<long, TGParam>, CList<long>) ParseMatchPattern(long f, Ident? pi, CTree<long, TGParam> tgs,
            BTree<long,object> m)
        {
            // the current token is LPAREN
            var svg = CList<long>.Empty;
            var pm = cx.parsingGQL;
            cx.parsingGQL = Context.ParsingGQL.Match;
            (var n, svg, tgs) = ParseMatchExp(svg, pi, tgs, f, tok, m);
            // state M20
            tgs += n.state;
            lxr.tgs = CTree<long, TGParam>.Empty;
            cx.parsingGQL = pm; 
            return (tgs, svg);
        }
        static int _pigi=0;
        /// <summary>
        /// Graph: Node Path.
        /// Path: { Edge (Node | ('{' Graph '}')}.
        /// Node: '(' GraphItem ')'.
        /// Edge: '-[' GraphItem ']->' | '<-[' GraphItem ']-' | '->'  | '<-'  .
        /// GraphItem: [Value][Label][doc]. // labels are in role.dbobjects or made PTypes, become longs
        /// Label: ':' (id|Value){(':'|'&')(id|Value)}. // in this version that is the limit of complexity
        /// </summary>
        /// <param name="svg">The graph fragments so far</param>
        /// <param name="ln">A list of preceding nodes to attach the new nodes or edges</param>
        /// <returns>A list of preceding nodes with the new one at the end, and the list of all the fragments seen</returns>
        (GqlNode, ObTree) ParseInsertGraphItem(ObTree svg, bool sch = false, GqlNode? ln = null)
        {
            var pigi = ++_pigi;
            GqlNode? an = null;
            var ahead = ObTree.Empty;
            GqlNode? r = null;
            var og = lxr.tgs;
            Domain? dm = null;
            TypedValue ac = TNull.Value;
            string se = "";
            if (Match(Qlx.LBRACE)) // immediately followed by LPAREN
            {
                var si = new Ident(this);
                Next();
                var (lf, _) = ParseInsertGraphItem(svg);
                if (lf._Type(cx, lf.domain, lf.defpos) is Domain dr && dr != lf.domain)
                {
                    lf += (DBObject._Domain, dr);
                    lf = (GqlNode)cx.Add(lf);
                }
                var es = new CList<long>(lf.defpos);
                while (Match(Qlx.COMMA))
                {
                    Next();
                    (var rg, _) = ParseInsertGraphItem(svg);
                    es += rg.defpos;
                }
                Mustbe(Qlx.RBRACE);
                r = (GqlNode)cx.Add(new GqlSet(cx, si, lf.domain, es));
            }
            else
            {
                lxr.tgs = CTree<long, TGParam>.Empty;
                var ro = cx.role;
                var pi = new Ident(this);
                if (tok == Qlx.Id)
                    Next();
                var cn = (lxr.val != TNull.Value) ? lxr.val.ToString() : "";
                var ab = Mustbe(Qlx.LPAREN, Qlx.LBRACK, Qlx.ARROWBASE, Qlx.RARROW, Qlx.ARROWR, Qlx.ARROWL,
                    Qlx.TILDE, Qlx.ARROWBASETILDE, Qlx.RBRACKTILDE);
                Domain at = ab switch { Qlx.LPAREN or Qlx.ARROWL or Qlx.ARROWR => Domain.NodeType, _ => Domain.EdgeType };
                if (ln != null && (ab == Qlx.ARROWBASE || ab == Qlx.RARROW || ab == Qlx.ARROWR || ab == Qlx.ARROWL
                    || ab == Qlx.TILDE || ab == Qlx.RBRACKTILDE || ab == Qlx.ARROWBASETILDE))
                    ac = new TConnector(ab, cn, ln.domain);
                var b = new Ident(this);
                var bound = cx.bindings.Contains(cx.names[b.ident].Item2);
                var nb = b;
                long id = -1L;
                var lp = LexLp();
                QlValue? nd = null;
                if (tok == Qlx.Id)
                {
                    if (cx.role.dbobjects.Contains(b.ident))
                        throw new DBException("42104", b.ident);
                    var ix = cx.names[b.ident].Item2;
                    if (ix <= 0L)
                    {
                        id = lp;
                        if (cx._Ob(b.uid) is DBObject bo)
                            cx.Add(b.ident, lp, bo);
                        else
                            cx.names += b;
                    }
                    else
                    {
                        id = ix;
                        bound = true;
                        nd = cx.obs[id] as QlValue ?? throw new PEException("PE80201");
                    }
                    Next();
                }
                if (!bound)
                {
                    nb = new Ident(nb.ident, LexLp());
                    cx.names += (nb.ident, (nb.lp, nb.uid));
                }
                Qlx tk = tok;
                if (tok == Qlx.COLON)
                {
                    if (bound && b.ident != "COLON")
                        throw new DBException("42104", b.ident);
                    Next();
                    dm = ParseLabelClause(at, true,
                        b.ident, (ab == Qlx.LPAREN) ? null : (Table)((ln?.domain) ?? throw new PEException("PE42562")));
                    if (dm.OnInsert(cx,/* at,*/ 0L) is CTree<Domain, bool> ds && ds.Count == 1L && ds.First()?.key() is Domain df
                            && df.defpos > 0)
                        dm = df;
                    if (ac is TConnector ad && dm is Table ea && ea.defpos > 0 && ln != null)
                        ac = ea.PreConnect(cx, ab, ln.domain, ad.cn);
                }
                else if (!cx.names.Contains(b.ident)) // unlabelled node
                    dm = (Domain)(cx.Add(new PNodeType(cx.db.nextPos, cx)) ?? throw new DBException("42105"));
                var dc = CTree<string, QlValue>.Empty;
                CTree<long, bool>? wh = null;
                dm ??= Domain.TableType;
                if (tok == Qlx.LBRACE)
                {
                    Next();
                    while (tok != Qlx.RBRACE && dm is not null)
                    {
                        var (n, v) = GetDocItem(lp, dm, sch);
                        if (dm.name is not null && cx._Ob(b.uid) is DBObject bo)
                        {
                            var px = b.uid;
                            var ic = new Ident(n.ident, px, null);
                            var it = new Ident(dm.name, px, null);
                            var iq = new Ident(b, ic);
                            var iu = new Ident(it, ic);
                            cx.Add(iu.ident, lp, bo); // does cx.names += (iu.ident,px)  and children
                            cx.names += (iq.ident, (lp, px));
                            cx.names += (ic.ident, (lp, px));
                        }
                        dc += (n.ident, v);
                        if (tok == Qlx.COMMA)
                            Next();
                    }
                    Mustbe(Qlx.RBRACE);
                }
                else
                    if (dm is not null && cx._Ob(nd?.domain.defpos ?? -1L) is Table rt)
                        dm = rt;
                var m = BTree<long, object>.Empty + (SqlValueExpr.Op, tk);
                se = "";
                if (Match(Qlx.RPAREN))
                {
                    Next();
                    if (Match(Qlx.ARROWL, Qlx.ARROWR) && lxr.val is TChar ea && dm?.defpos < 0L)
                    {
                        se = ea.ToString();
                        if (tok == Qlx.ARROWR)
                            dc += (ea.ToString(), SqlNull.Ref);
                    }
                }
                else if (ln is not null || ab == Qlx.LBRACK)
                {
                    cn = (lxr.val != TNull.Value) ? lxr.val.ToString() : "";
                    var ba = (ab == Qlx.ARROWL) ? ab : Mustbe(Qlx.ARROW, Qlx.RARROWBASE, Qlx.ARROWTILDE, Qlx.RBRACKTILDE);
                    (an, ahead) = ParseInsertGraphItem(ahead, sch);
                    m += (GqlNode.PreCon, ac);
                    m += (GqlNode.PostCon, (dm as Table)?.PostConnect(cx, ba, an.domain, cn) ?? TNull.Value); // TBD
                    if (ln != null)
                    {
                        var s = (CTree<GqlNode, Qlx>)(m[GqlNode.Before] ?? CTree<GqlNode, Qlx>.Empty);
                        m += (GqlNode.Before, s + (ln, ab)); // ??
                    }
                    if (an != null)
                    {
                        var s = (CTree<GqlNode, Qlx>)(m[GqlNode.After] ?? CTree<GqlNode, Qlx>.Empty);
                        m += (GqlNode.After, s + (an, ab)); //?
                    }
                }
                else
                    Mustbe(Qlx.RPAREN, Qlx.RBRACK, Qlx.RBRACKTILDE, Qlx.ARROWBASETILDE);
                if (ln != null && ab == Qlx.ARROWR && ac is TConnector pc)
                {
                    // for edge arrows construct reference columns if not found
                    var found = false;
                    for (var c = ln.domain.colRefs.First(); c != null; c = c.Next())
                    {
                        if (cx.db.objects[c.key()] is TableColumn cc
                            && (se=="" || cc.NameFor(cx)==se)
                        && cc.domain.elType?.defpos == pc.rd.defpos)
                            found = true;
                    }
                    if (!found)
                    {
                        var np = cx.db.nextPos;
                        var nn = pc.cn; // et.NameFor(cx);
                        var lt = ln.domain as Table ?? throw new PEException("PE49341");
                        if (dm is null) throw new PEException("PE49342");
                        cx.Add(new PColumn3(lt, nn, dm,
                            pc.cm?.ToString() ?? "", pc.cm ?? TMetadata.Empty,
                            cx.db.nextStmt, cx.db.nextPos, cx));
                        if (cx.obs[cx.names[pc.cn].Item2] is SqlReview sr)
                            cx.names += (pc.cn, (np, np));
                    }
                }
                if (ln != null && ab == Qlx.ARROWL && ac is TConnector qc)
                {
                    // for edge arrows construct reference columns if not found
                    if (dm is null) throw new PEException("PE49343");
                    var found = false;
                    for (var c = dm.colRefs.First(); c != null; c = c.Next())
                    {
                        if (cx.db.objects[c.key()] is TableColumn cc
                          && (se == "" || cc.NameFor(cx) == se)
                        && cc.domain.elType?.defpos == qc.rd.defpos)
                            found = true;
                    }
                    if ((!found) && ln.domain.defpos > 0)
                    {
                        var np = cx.db.nextPos;
                        var nn = qc.cn; // et.NameFor(cx);
                        var rt = dm as Table ?? throw new PEException("PE49344");
                        cx.Add(new PColumn3(rt, nn, ln.domain,
                            qc.cm?.ToString() ?? "", qc.cm ?? TMetadata.Empty,
                            cx.db.nextStmt, cx.db.nextPos, cx));
                        if (cx.obs[cx.names[qc.cn].Item2] is SqlReview sr)
                            cx.names += (qc.cn, (np, np));
                    }
                }
                if (cx.obs[id] is GqlNode rr)
                    r = new GqlReference(cx, LexLp(), lp, (dm is null) ? rr : rr + (DBObject._Domain, dm), m);
                else
                    r = (ab == Qlx.LPAREN) ? new GqlNode(nb, BList<Ident>.Empty, cx, dc, lxr.tgs,
                        (Table)(dm??throw new PEException("PE42563")), m)
                        : new GqlEdge(nb, BList<Ident>.Empty, cx, dc, lxr.tgs,
                         (Table)(dm??throw new PEException("PE42568")), m + (SqlValueExpr.Modifier, ab));
                if (GqlNode._Type(r.domain, cx, r.docValue, BTree<long,object>.Empty) is Domain dr && dr != r.domain)
                {
                    r += (DBObject._Domain, dr);
                    r = (GqlNode)cx.Add(r);
                }
                if (wh is not null)
                    r += (RowSet._Where, wh);
                cx.Add(b.ident, lp, r);
            }
            cx.Add(r);
            svg += (r.defpos,r);
            if (Match(Qlx.ARROWL, Qlx.ARROWR))
            {
                var xn = (lxr.val!=TNull.Value)?lxr.val?.ToString():null;
                var nw = tok;
                Next();
                var braceseen = (Match(Qlx.LBRACE)); // might be several to attach
                if (braceseen) 
                    Next();
                for(; ;)
                {
                    if (nw == Qlx.ARROWR && xn!=null)
                        r = (GqlNode)cx.Add(r + (GqlNode.DocValue, r.docValue + (xn, SqlNull.Ref)));
                    var (rn, rvg) = ParseInsertGraphItem(ObTree.Empty, false, r);
                    svg += rvg;
                    if (nw == Qlx.ARROWR) // a reference to rn gets added to r
                    {
                        if (rn is GqlReference gg && cx.obs[gg.refersTo] is GqlNode go)
                            rn = go;
                        var rd = Table.FindOrCreateRefDomain(cx, rn.domain);
                        var found = false;
                        var nn = xn;
                        for (var c = r.domain.colRefs.First(); c != null; c = c.Next())
                            for (var d = c.value().First(); d != null; d = d.Next())
                            {
                                if (cx.db.objects[d.key()] is TableColumn cc
                                    && cx.db.objects[c.key()] is Table ct
                                && ((cc.domain.defpos == rd.defpos
                                      && (se == "" || cc.NameFor(cx) == se))
                                    || (cc.domain.kind==Qlx.SET && cc.domain.elType?.defpos==rd.defpos)))
                                {
                                    found = true;
                                    nn ??= cc.NameFor(cx);
                                    ac = TConnector.New(cx, ct, nw, nn, cc.domain, cc.defpos);
                                }
                            }
                        if (!found)
                        {
                            var tb = (Table)r.domain;
                            if (tb.defpos < 0)
                                tb = (Table)(cx.Add(new PTable(r.NameFor(cx),r.domain, cx.db.nextPos, cx))
                                    ?? throw new DBException("42105"));
                            var np = cx.db.nextPos;
                            nn ??= rn.domain.NameFor(cx);
                            tb = (Table)(cx.Add(new PColumn3(tb, nn, rd,"", TMetadata.Empty,
                                cx.db.nextStmt, np, cx))??tb);
                            if (cx.obs[cx.names[nn].Item2] is SqlReview sr)
                                cx.names += (nn, (np, np));
                            ac = TConnector.New(cx, tb, nw, nn, rd, np);
                        }
                        r += (GqlNode.PostCon, ac);
                        cx.obs += (r.defpos, r);
                        var sa = r.after ?? CTree<GqlNode, Qlx>.Empty;
                        r += (GqlNode.After, sa + (rn, nw));
                        svg += (r.defpos, r);
                        cx.Add(r);
                    }
                    else 
                    {
                        var found = false;
                        for (var bb = (rn.domain as Table)?.refCols.First();
                            bb != null && !found; bb = bb.Next())
                            if (cx.db.objects[bb.key()] is TableColumn bc 
                                && (dm is null || bc.tabledefpos == dm?.defpos))
                            {
                                for (var cb = (dm?.infos[cx.role.defpos]?.metadata[Qlx.REFERENCES] as TSet)?.First();
                                    cb != null; cb = cb.Next())
                                    if (cb.Value() is TConnector cc && cc.rd.defpos == rn.domain?.defpos
                                         && (se == "" || bc.NameFor(cx) == se)
                                        && cc.q == Qlx.TO)
                                    {
                                        r += (GqlNode.PostCon, cc);
                                        var sa = r.after ?? CTree<GqlNode, Qlx>.Empty;
                                        r += (GqlNode.After, sa + (rn, nw)); //?
                                        cx.obs += (r.defpos, r);
                                        svg += (r.defpos, r);
                                        found = true;
                                        break;
                                    }
                                if (bc.infos[cx.role.defpos]?.metadata[Qlx.CONNECTING] is TConnector cd
                                    && (se == "" || bc.NameFor(cx) == se)
                                    && cd.q == Qlx.TO)
                                {
                                    r += (GqlNode.PostCon, cd);
                                    var sa = r.after ?? CTree<GqlNode, Qlx>.Empty;
                                    r += (GqlNode.After, sa + (rn, nw)); //?
                                    cx.obs += (r.defpos, r);
                                    svg += (r.defpos, r);
                                    found = true;
                                }
                            }
                        if (!found)// a reference to r gets added to an (ARROWL) or ln (ARROWR)
                        {
                            var nn = xn ?? r.domain.NameFor(cx);
                            if (rn is GqlReference gr && cx.obs[gr.refersTo] is GqlNode gn)
                                rn = gn;
                            if (r._Type(cx, r.domain, r.defpos) is Domain dd && dd != r.domain)
                            {
                                r += (DBObject._Domain, dd);
                                r = (GqlNode)cx.Add(r);
                            }
                            var dr = Table.FindOrCreateRefDomain(cx, r.domain);
                            for (var c = rn.domain?.colRefs[r.domain.defpos]?.First(); c != null; c = c.Next())
                            {
                                if (cx.db.objects[c.key()] is TableColumn cc 
                                    && (se=="" || se==cc.NameFor(cx))
                                    && r.domain is Table ct
                                && (cc.domain.elType?.defpos == dr.elType?.defpos
                                || cc.domain.elType?.elType?.defpos == dr.elType?.defpos))
                                {
                                    found = true;
                                    ac = TConnector.New(cx, ct, nw, nn, dr, cc.defpos);
                                }
                            }
                            if (nn != " Null" && !found)
                            {
                                var rt = cx.db.objects[rn?.domain?.defpos ?? -1L] as Table ?? throw new PEException("PE54831");
                                if (rt.defpos <= 0L)
                                    rt = (Table)(cx.Add(new PNodeType(cx.db.nextPos, cx)) ?? throw new DBException("42105"));
                                var np = rt.names[nn].Item2;
                                if (np <= 0L)
                                {
                                    np = cx.db.nextPos;
                                    rt = (Table)(cx.Add(new PColumn3(rt, nn, dr,
                                        "", TMetadata.Empty,
                                        cx.db.nextStmt, np, cx))??throw new DBException("42105"));
                                }
                                if (cx.obs[cx.names[nn].Item2] is SqlReview sr)
                                    cx.names += (nn, (np, np));
                                ac = TConnector.New(cx, rt, nw, nn, dr, np);
                            }
                            if (rn == null) throw new PEException("PE44362");
                            rn += (GqlNode.DocValue, rn.docValue + (r.domain.name, r));
                            rn += (GqlNode.Before, new CTree<GqlNode,Qlx>(r,nw)); // ?
                            var sa = r.after ?? CTree<GqlNode, Qlx>.Empty;
                            r += (GqlNode.After, sa + (rn, nw)); //?
                            cx.obs += (r.defpos, r);
                            svg += (r.defpos, r);
                            rn += (GqlNode.PreCon, ac);
                        }
                    }
                    cx.Add(rn);
                    svg += (rn.defpos,rn);
                    if (braceseen && Match(Qlx.COMMA))
                        Next();
                    else
                        break;
                }
                if (braceseen)
                    Mustbe(Qlx.RBRACE); 
            }
            if (an != null)
            {
                svg += ahead;
                r = an;
            }
            lxr.tgs = og;
            return (r, svg);
        }
        /// <summary>
        /// MatchPattern: '(' MatchItem ')' { (MatchEdge|MatchPath) MatchPattern } .
        /// MatchEdge: '-[' MatchItem ']->' | '<-[' MatchItem ']-'.
        /// MatchItem: [Value][Label][doc | WhereClause ].
        /// MatchPath: '[' MatchPattern ']' MatchQuantifier .
        /// Label: ':' (id|Value)[Label].
        /// MatchQuanitifier : '?' | '*' | '+' | '{'int','[int]'}' .
        /// </summary>
        /// <param name="svg">The graph fragments so far</param>
        /// <param name="ln">The node to attach the new edge</param>
        /// <returns>An GqlNode for the new node or edge, the list of all the pattern fragments, and TGParams</returns>
        (GqlNode, CList<long>, CTree<long, TGParam>) ParseMatchExp(CList<long> svg, Ident? pi, 
            CTree<long, TGParam> tgs, long f, Qlx lt, BTree<long,object> m, Ident? ln = null, GqlNode? bf = null)
        {
            // state M21
            var st = CTree<long, TGParam>.Empty; // for match
            var ab = tok; // LPAREN, ARROWBASE, RARROW, LBRACK, TILDE, ARROWBASETILDE, ARROWL, ARROWR
            Domain ad = ab switch {Qlx.LPAREN or Qlx.ARROWL or Qlx.ARROWR=>Domain.NodeType,_=>Domain.EdgeType }; 
            var ae = lxr.val;
            lxr.tga = f;
            var ei = new Ident(this);
     //       lxr.tgt = Names.Empty;
            var pgg = lxr.tgg;
            var og = lxr.tgs;
            lxr.tgs = CTree<long, TGParam>.Empty;
            if (tok == Qlx.LBRACK)
                lxr.tgg |= TGParam.Type.Group;
            TypedValue po = TNull.Value;
            Qlx ba = Qlx.NO;
            var cn = (lxr.val!=TNull.Value)?lxr.val.ToString():"";
            if (Match(Qlx.ARROWR, Qlx.ARROWL))
            {
                Next();
                Mustbe(Qlx.LPAREN);
            } else Mustbe(Qlx.LPAREN, Qlx.TILDE, Qlx.ARROWBASETILDE, Qlx.RBRACKTILDE, Qlx.ARROWBASE, 
                Qlx.RARROW, Qlx.LBRACK);
            GqlNode? r = null;
            GqlNode? an = null;
            var b = new Ident(this);
            if (Match(Qlx.Id))
            {
                var ot = tok;
                var ov = lxr.val;
                Next();
                if (!Match(Qlx.COLON, Qlx.LBRACE, Qlx.RPAREN))
                {
                    var on = cx.names;
                    tok = lxr.PushBack(ot);
                    lxr.val = ov;
                    var be = ParseSqlValue(m + (DBObject._Domain, Domain.TypeSpec));
                    if (be.domain.kind == Qlx.REF && cx._Ob(be.domain.target) is Table tg)
                    {
                        r = (GqlNode)cx.Add(new GqlReference(cx.GetUid(), be, tg));
                        cx.names = on + (b.ident, (b.uid, be.defpos));
                    }
                }
                else if (cx.obs[cx.names[b.ident].Item2] is GqlNode ob)
                        r = new GqlReference(cx, b.lp, b.uid, ob, BTree<long, object>.Empty);
            }
            long id = -1L;
            Domain? dm = null;
            var ahead = CList<long>.Empty;
            if (ab == Qlx.LBRACK)
            {
                if (r is not null)
                    throw new DBException("42002", b.ident);
                // state M22
                var (tgp, svp) = ParseMatchPattern(f, pi, lxr.tgs, m);
                var pe = cx.obs[svp.Last()?.value() ?? -1L] as GqlNode;
                var ps = cx.obs[svp.First()?.value() ?? -1L] as GqlNode;
                Mustbe(Qlx.RBRACK);
                // state M23
                lxr.tgg = pgg;
                var qu = (-1, 0);
                if (Match(Qlx.QMARK, Qlx.TIMES, Qlx.PLUS, Qlx.LBRACE))
                    qu = ParseMatchQuantifier();
                // state M24
                tgs += tgp;
                (var sa, ahead, tgs) = ParseMatchExp(ahead, pi, tgs, f, ab, m, ln, pe);
                if (pi != null)
                {
                    r = new GqlPath(pi.uid, cx, svp, qu, ln?.uid ?? -1L, sa.defpos);
                    if (pe?.before is CTree<GqlNode,Qlx> ge && ge.First()?.key().postCon is TConnector ce)
                        r += (GqlNode.PostCon, ce);
                }
                if (bf?.domain.defpos < 0 && ps?.domain.defpos > 0)
                    cx.Add(bf + (DBObject._Domain, ps.domain));
                if (sa?.domain.defpos < 0 && pe?.domain.defpos > 0)
                    cx.Add(sa += (DBObject._Domain, pe.domain));
                // to state M34
            }
            else
            {
                // state M25
                var lp = LexLp();
                if (tok == Qlx.Id)
                {
                    var ix = cx.names[b.ident].Item2;
                    if (lxr.tgs[lp] is TGParam ig)
                        st += (-(int)Qlx.Id, ig);
                    if (ix <0L)
                    {
                        id = lp;
                        cx.names += b;
                    }
                    else
                        id = ix;
                    Next();
                }
                // state M26
                if (tok == Qlx.COLON)
                {
                    if (r is not null)
                        throw new DBException("42002", b.ident);
                    lxr.tex = true; // expect a Type
                    Next();
                    var s = cx.names[b.ident].Item2;
                    if (s == 0L) throw new DBException("42000");
                    dm = ParseLabelClause(ad, false, b.ident);
                    cx.bindings += (b.uid, dm);
                    var di = dm.infos[cx.role.defpos];
                    TGParam.Type pg = (dm.kind == Qlx.ARRAY) ? TGParam.Type.Path
                            : (di != null && di.metadata.Contains(Qlx.NODETYPE)) ? TGParam.Type.Node
                            : (di != null && di.metadata.Contains(Qlx.EDGETYPE)) ? TGParam.Type.Edge
                            : (dm.defpos < 0) ? TGParam.Type.Maybe
                            : TGParam.Type.Type;
                    if (lxr.tgs[lp] is TGParam ig && dm is not null)
                    {
                        Domain nd = dm;
                        if (ig.type.HasFlag(TGParam.Type.Group))
                        {
                            nd = new Domain(-1L, Qlx.ARRAY, dm);
                            pg |= TGParam.Type.Group;
                        }
                        lxr.tgs += (lp, new TGParam(ig.uid, ig.value, nd, pg, f));
                    }
                }
                else if (cx.obs[cx.names[b.ident].Item2] is GqlNode br)
                {
                    r = new GqlReference(b.uid,br,(Table)br.domain);
                    dm = (Table)r.domain;
                }
                // state M29
                var dc = CTree<string,QlValue>.Empty;
                if (dm is not null)
                    cx.AddDefs(lp,dm);
                dm ??= Domain.TableType;
                CTree<long, bool>? wh = null;
                if (tok == Qlx.LBRACE)
                {
                    if (r is not null)
                        throw new DBException("42002", b.ident);
                    lxr.tex = false; // expect a Value
                    Next();
                    while (tok != Qlx.RBRACE)
                    {
                        var (n, v) = GetDocItem(lp,dm);
                        dc += (n.ident, v);
                        if (tok == Qlx.COMMA)
                            Next();
                    }
                    Mustbe(Qlx.RBRACE);
                }
                var al = CTree<Domain, bool>.Empty;
                if (dm.defpos < 0)
                {
                    for (var c = cx.db.unlabelledNodeTypes?.First(); c != null; c = c.Next())
                        for (var e = c.value().First(); e != null; e = e.Next())
                            if (cx._Ob(e.key()) is Table t)
                            {
                                for (var d = dc.First(); d != null; d = d.Next())
                                    if (!c.key().Contains(d.key()))
                                        goto skip;
                                for (var d = al.First(); d != null; d = d.Next())
                                    if (t.EqualOrStrongSubtypeOf(d.key()))
                                        goto skip;
                                al += (t, true);
                            skip:;
                            }
                    if (al.Count > 0L)
                        if (al.Count == 1L)
                            dm = (Table?)al.First()?.key();
                        else // make a union type
                            dm = (Domain)cx.Add(new Domain(cx.GetUid(), Qlx.UNION, al, cx.role.defpos));
                }
                if ((dm is null || dm.defpos<0) &&  dc.Count > 0L)
                {
                    for (var c = (cx.role.nodeTypes?.First())??cx.role.dbobjects?.First(); c != null; c = c.Next())
                        if (cx._Ob(c.value()) is Table t)
                        {
                            for (var d = dc.First(); d != null; d = d.Next())
                                if (!t.names.Contains(d.key()))
                                    goto skip;
                            for (var d = al.First(); d != null; d = d.Next())
                                if (t.EqualOrStrongSubtypeOf(d.key()))
                                    goto skip;
                            al += (t, true);
                        skip:;
                        }
                    for (var c = (cx.role.edgeTypes?.First()); c != null; c = c.Next())
                        if (cx._Ob(c.value()) is Table t)
                        {
                            for (var d = dc.First(); d != null; d = d.Next())
                                if (!t.names.Contains(d.key()))
                                    goto skip;
                            for (var d = al.First(); d != null; d = d.Next())
                                if (t.EqualOrStrongSubtypeOf(d.key()))
                                    goto skip;
                            al += (t, true);
                        skip:;
                        }
                    if (al.Count > 0L)
                        if (al.Count == 1L)
                            dm = (Table?)al.First()?.key();
                        else
                            dm = (Domain)cx.Add(new Domain(cx.GetUid(), Qlx.UNION, al, cx.role.defpos)); 
                }
                if (dc.Count==0L && bf!=null && ab!=Qlx.LBRACK && dm==Domain.TableType) // limit dm by arrow (ab,ae)?
                {
                    al = CTree<Domain, bool>.Empty;
                    var bl = CTree<Domain, bool>.Empty;
                    for (var c = cx.role.edgeTypes?.First() ?? cx.role.nodeTypes?.First() ?? cx.role.dbobjects?.First();
                        c != null; c = c.Next())
                        if (cx._Ob(c.value()) is Table t && t.colRefs != CTree<long, CTree<long, bool>>.Empty
                            && t.infos[cx.role.defpos]?.metadata[Qlx.REFERENCES] is TSet ts)
                            for (var d = ts.First(); d != null; d = d.Next())
                                if (d.Value() is TConnector tc && t.Connects(bf, ab, ae, tc))
                                {
                                    al += (t, true);
                                    bl += (tc.rd, true);
                                }
                    if (al.Count > 0L)
                        if (al.Count == 1L)
                            dm = (Table)(al.First()?.key()??throw new PEException("PE42561"));
                        else
                            dm = new Table(-1L, Qlx.UNION, al, cx.role.defpos);
                    if (bf.domain.defpos < 0 && bl.Count>0L) // constrain bf?
                        if (bl.Count == 1L && bl.First()?.key() is Domain bd)
                            cx.Add(bf + (DBObject._Domain, bd));
                        else
                            cx.Add(bf + (DBObject._Domain, new Domain(-1L, Qlx.UNION, bl, cx.role.defpos)));
                }
                // state M30
                if (tok == Qlx.WHERE)
                {
                    if (r is not null)
                        throw new DBException("42002", b.ident);
                    var cd = cx.names;
                    var od = dm ?? Domain.TypeSpec;
                    cx.names += b;
                    if (dm?.defpos > 0L)
                        cx.defs += (b.uid, dm.names);
                    var rs =_From(b, od, od, Grant.Privilege.NoPrivilege, lp);
                    wh = ParseWhereClause(m+(DBObject._From,b.uid)+(DBObject.Scope,lp)+(MatchStatement.GDefs,tgs));
                    cx.names = cd;
                    cx.obs -= b.uid; // wow
                }
         //       cx.defs -= cx.sD-1;
                st += lxr.tgs;
                TypedValue pr = bf?.postCon ?? TNull.Value;
                dm ??=cx.obs[cx.names[b.ident].Item2]?.domain as Table;
                dm ??= cx.obs[(cx.obs[cx.names[b.ident].Item2]?.domain as TableRowSet)?.target ?? -1L] as Table;
                var ed = cx.db.objects[dm?.defpos??-1L] as Table?? r?.domain as Table;
                // state M31
                if (ln is not null)
                {
                    if ((ed is null || ed.defpos < 0)
                    && cx._Ob(cx.obs[cx.names[ln.ident].Item2]?.domain.target ?? -1L) is Table tt)
                        ed = tt;
                    if (ed?.colRefs.Count > 0L)
                        pr = ed.PreConnect(cx, ab, bf?.domain ?? Domain.TableType, cn);
                    if ((pr as TConnector)?.rd.defpos>0==false && bf?.domain is Table bt && bt.colRefs.Count > 0L)
                        pr = bt.PostConnect(cx, ab, dm ?? Domain.TableType, cn);
                    if (pr == TNull.Value)
                        pr = new TConnector(ab, cn, Domain.TableType);
                    lt = ab;
                    if (ln.ident != "COLON" && st[ln.uid] is TGParam lg)
                        st += (-(int)ab, lg);
                    lxr.tgs = CTree<long, TGParam>.Empty;
                }
                cn = (lxr.val is TChar cl) ? cl.ToString() : "";
                ba = Mustbe(Qlx.LPAREN, Qlx.RPAREN, Qlx.TILDE, Qlx.RBRACKTILDE, Qlx.ARROW, 
                    Qlx.RARROWBASE, Qlx.RBRACK); // -> RPAREN if ln is null
                r ??= cx.obs[id] as GqlReference;
                po = ed?.PostConnect(cx, ba, Domain.TableType, cn)??TNull.Value; // ->Null if ln is null
                if (po == TNull.Value && Match(Qlx.ARROWL, Qlx.ARROWR))
                    po = new TConnector(tok, "", Domain.TableType);
                if (po == TNull.Value && Match(Qlx.TILDE))
                    po = new TConnector(Qlx.WITH, "", Domain.TableType);
                var le = (ln != null && cx.names[ln.ident].Item2 is long pl && pl >= 0L) ? pl : ln?.uid?? -1L;
                if (r is null && dm is not null)
                {
                    var ml = m;
                    if (pr != TNull.Value)
                        ml += (GqlNode.PreCon, pr);
                    if (po != TNull.Value)
                        ml += (GqlNode.PostCon, po);
                    if (bf != null)
                    {
                        if (ba == Qlx.RPAREN)
                            if (bf.postCon is TConnector bc 
                                && (dm is null || bc.rd.EqualOrStrongSubtypeOf(dm)==true))
                                dm = (Table)bc.rd;
                            else if (dm is null || bf.domain.EqualOrStrongSubtypeOf(dm))
                                dm = (Table)(bf.domain??throw new PEException("PE42565"));
                        ml = ml + (GqlNode.Before, new CTree<GqlNode,Qlx>(bf,tok)) + (SqlValueExpr.Modifier, lt); // ?
                    }
           //         var ld = cx.obs[cx.names[ln?.ident ?? ""].Item2]?.domain;
                    r = ba switch
                    {
                        // for GqlNode, use available type information from the previous node 
                        Qlx.RPAREN => new GqlNode(cx, b, BList<Ident>.Empty, dc, st, dm, ml),
                        // and for GqlEdge look at available connector information
                        Qlx.RBRACK or Qlx.ARROW or Qlx.RARROWBASE or Qlx.TILDE or Qlx.RBRACKTILDE
                            or Qlx.ARROWBASETILDE
                                => new GqlEdge(b, BList<Ident>.Empty, cx, dc, st, dm as Table??Domain.TableType, ml),
                        _ => throw new DBException("42000", ab).Add(Qlx.MATCH_STATEMENT, new TChar(ab.ToString()))
                    };
                    if (wh is not null)
                        r += (RowSet._Where, wh);
                }
                else if (r is GqlReference gr)
                {
                    if (pr != TNull.Value)
                        gr += (GqlNode.PreCon, pr);
                    if (po != TNull.Value)
                        gr += (GqlNode.PostCon, po);
                    if (bf != null)
                        gr += (GqlNode.Before, new CTree<GqlNode, Qlx>(bf, tok)); // ?
                    r = gr;
                }
            }
            if (r is not null)
                cx.Add(r);
            // state M32
            if (Match(Qlx.LPAREN, Qlx.ARROWBASETILDE, Qlx.TILDE, Qlx.ARROWBASE, Qlx.RARROW, Qlx.LBRACK,
                Qlx.ARROWR, Qlx.ARROWL))
                (an, ahead, tgs) = ParseMatchExp(ahead, pi, tgs, f, lt, m, b, r);
            // state M33
            if (r is null)
                throw new DBException("42000", "MatchExp").Add(Qlx.MATCH_STATEMENT, new TChar(an?.name??"??"));
            if (r is GqlEdge && an is not null)
            {
                // an may give us an updated version of postCon
                var oo = r.postCon as TConnector ?? new TConnector(ba, "", Domain.TypeSpec);
                if (an.postCon is TConnector ac && ac.rd.defpos > 0)
                {
                    var nc = new TConnector(ba, (cn != "") ? cn : oo.cn,
                        (an.domain.EqualOrStrongSubtypeOf(oo.rd)) ? an.domain : Domain.TypeSpec, oo.cp);
                    r = r.Add(cx, an, st, LexLp(), nc);
                    if (cx.db.objects[oo.cp] is TableColumn cc && cx.db.objects[cc.tabledefpos] is Table ct)
                        cx.Add(ct.Add(cx, nc));
                }
            }
            cx.Add(r);
            tgs += r.state;
            svg += r.defpos;
            svg += ahead;
   //         cx.DecSD();
            lxr.tgs = og;
            return (r, svg, tgs);
        }
        Domain ParseLabelClause(Domain dm, bool create = true, string? a = null, Table? lt = null, Table? at = null)
        {
            var lp = LexLp();
            var id = new Ident(this);
            Mustbe(Qlx.Id);
            PType pt;
            Domain r = cx.FindTable(id.ident) ?? dm;
            if (r.defpos < 0 && create && Match(Qlx.DOUBLEARROW, Qlx.IMPLIES, Qlx.COLON))
            {
                Next();
                pt = PType2.Create(id.ident, r, ParseTypeReferenceList(Qlx.COMMA), cx.db.nextStmt, cx.db.nextPos, cx);
                var nt = (Table)(cx.Add(pt) ?? throw new DBException("42105"));
                r = (Table)cx._Add(nt.Relocate(pt.defpos));
                var ab = tok;
                while (Match(Qlx.VBAR, Qlx.AMPERSAND))
                {
                    var al = new CTree<Domain, bool>(r, true);
                    Next();
                    al += (ParseLabelClause(dm), true);
                    r = (ab == Qlx.VBAR) ? new Table(lp, Qlx.UNION, al, cx.role.defpos)
                        : (Table)(cx.Add(PType2.Create("" + lp, r, al, cx.db.nextStmt, cx.db.nextPos, cx))
                        ?? throw new DBException("42105"));
                }
            }
            else  if (r.defpos<0 && cx.parsingGQL==Context.ParsingGQL.Insert)
            {
                r = (Table)(cx.Add(PType2.Create(id.ident, dm, CTree<Domain,bool>.Empty, cx.db.nextStmt, cx.db.nextPos, cx)) ?? throw new DBException("42105"));
                cx.bindings += (id.uid, r);
            } 
            else
            {
                var ab = tok;
                while (Match(Qlx.VBAR, Qlx.AMPERSAND))
                {
                    var al = new CTree<Domain, bool>(r, true);
                    var op = tok switch { Qlx.VBAR=>Qlx.UNION, Qlx.AMPERSAND=>Qlx.INTERSECTION,_=>Qlx.NO};
                    Next();
                    al += (ParseLabelClause(dm), true);
                    if (ab == Qlx.VBAR)
                        r = new Table(lp, op, al, cx.role.defpos);
                    else
                    {
                        var found = false;
                        var rr = new Domain(-1L, Qlx.UNDER, al, cx.role.defpos);
                        for (var nd = cx.role.nodeTypes.First(); !found && nd != null; nd = nd.Next())
                            if (char.IsDigit(nd.key()[0]) && cx.db.objects[nd.value()] is Table d
                                && d.kind == Qlx.NODETYPE && d.super.CompareTo(al) == 0)
                            {
                                r = d;
                                found = true;
                            }
                        if (!found)
                            r = (Table)(cx.Add(PType2.Create("" + lp, r, al, cx.db.nextStmt, cx.db.nextPos, cx))
                            ?? throw new DBException("42105"));
                    }
                }
            }
            return r;
            /*
            var cp = LexLp();
            var neg = false;
            if (tok == Qlx.EXCLAMATION)
            {
                neg = true;
                Next();
            }
            var ab = tok;
            if (Match(Qlx.COLON, Qlx.DOUBLEARROW, Qlx.IMPLIES))
                Next();
            var c1 = new Ident(this);
            Mustbe(Qlx.Id);
            var left = cx.FindTable(c1.ident) ?? (Domain)cx.Add(new GqlLabel(c1, cx, lt, at,
                new BTree<long, object>(Domain.Kind, dm.kind)));
            if ((ab == Qlx.DOUBLEARROW || ab == Qlx.IMPLIES) && a!=null)
            {
                var right = cx.FindTable(a) ?? throw new DBException("42107", a);
                left += (Domain.Under, new CTree<Domain, bool>(right, true));
                var li = left.infos[cx.role.defpos] ?? new ObInfo(c1.ident, Grant.AllPrivileges));
                left += (DBObject.Infos, li + (ObInfo._Names, right.names));
            }
            else if (left.kind == Qlx.UNION && (lt is not null || at is not null))
            {
                var un = CTree<Domain, bool>.Empty;
                EdgeType? ee = null;
                for (var b = left.matchPatterns.First(); b != null; b = b.Next())
                    if (cx.db.objects[b.key().defpos] is EdgeType e)
                    {
                        ee = e;
                        un += (e, true);
                    }
                if (un.Count == 1 && ee is not null)
                    left = ee;
                else if (un.Count < left.matchPatterns.Count)
                    left = (Domain)cx.Add(new Domain(cx.GetUid(), Qlx.UNION, un));
            }
            if (left is GqlLabel)
                cx.bindings += (c1.uid, left);
            cx.Add(left);
            cx.Add(c1.ident, cp, left);
            if (neg)
            {
                left = new GqlLabel(cp, cx, -1L, left.defpos, new BTree<long, object>(Domain.Kind, Qlx.EXCLAMATION));
                cx.Add(left);
            }
            while (Match(Qlx.VBAR, Qlx.COLON, Qlx.AMPERSAND, Qlx.DOUBLEARROW))
            {
                cp = LexLp();
                ab = tok;
                Next();
                if (Match(Qlx.COLON, Qlx.DOUBLEARROW))
                    Next();
                var right = ParseLabelClause(Domain.NodeType, create, c1.ident, lt, at);
                cx.Add(right);
                left = new GqlLabel(cp, cx, left.defpos, right.defpos, new BTree<long, object>(Domain.Kind, ab)); // leave name empty for now
                cx.Add(left);
            }
            var ns = left.names;
            if (ns.Count == 0)
                ns = left.infos[cx.role.defpos]?.names ?? Names.Empty;
            if (ns.Count > 0)
                left += (ObInfo._Names, ns);
            return left; */
        }
        CTree<Domain,bool> ParseTypeReferenceList(Qlx dl)
        {
            var id = new Ident(this);
            Mustbe(Qlx.Id);
            var r = new CTree<Domain,bool>(cx.FindOrCreateTable(id.ident)??throw new DBException("42105"),true);
            while (Match(dl))
            {
                Next();
                id = new Ident(this);
                Mustbe(Qlx.Id);
                r += (cx.FindOrCreateTable(id.ident) ?? throw new DBException("42105"), true);
            }
            return r;
        }
            
 /*           var ab = tok;
            if (Match(Qlx.COLON, Qlx.DOUBLEARROW, Qlx.IMPLIES))
                Next();
            var c1 = new Ident(this);
            Mustbe(Qlx.Id);
            Domain ld = (cx._Ob(cx.role.dbobjects[c1.ident]) as UDType)
                ?? (cx._Ob(cx.role.dbobjects[cx.obs[c1.uid]?.Eval(cx)?.ToString() ?? ""]) as UDType)
                ?? ((dm.defpos == Domain.TypeSpec.defpos) ? (Domain)dm.Relocate(cx.GetUid()) : dm);
            QlValue left = new SqlLiteral(cp, new TTypeSpec(c1.ident, ld));
            /* if (ab == Qlx.DOUBLEARROW || ab == Qlx.IMPLIES)
                 left = new SqlTypeExpr(cp,Qlx.NO,left, null, 
                     new BTree<long, object>(Domain.Kind, ld.kind)
                     +(Domain.Under,new CTree<Domain,bool>(ld,true)));
             else 
            if (ld.kind == Qlx.UNION && (lt is not null || at is not null))
            {
                var un = CTree<Domain, bool>.Empty;
                UDType? ee = null;
                for (var b = ld.matchPatterns.First(); b != null; b = b.Next())
                    if (cx._Ob(b.key().defpos) is UDType e)
                    {
                        ee = e;
                        un += (e, true);
                    }
                if (un.Count == 1 && ee is not null)
                    ld = ee;
                else if (un.Count < ld.matchPatterns.Count)
                    ld = (Domain)cx.Add(new Table(cx.GetUid(), un));
            }
            if (left is SqlTypeExpr && cx.binding[left.defpos] is TTypeSpec sp)
                cx.bindings += (c1.uid, sp._dataType);
            cx.Add(left);
            cx.Add(c1.ident, cp, left);
            if (neg)
            {
                left = new SqlTypeExpr(cx.GetUid(), Qlx.NO, left, null, new BTree<long, object>(Domain.Kind, Qlx.EXCLAMATION));
                cx.Add(left);
            }
            while (Match(Qlx.VBAR, Qlx.COLON, Qlx.AMPERSAND, Qlx.DOUBLEARROW))
            {
                cp = LexLp();
                ab = tok;
                Next();
                if (Match(Qlx.COLON, Qlx.DOUBLEARROW))
                    Next();
                var right = ParseNodeLabelExpression(Domain.TypeSpec, c1.ident, lt, at);
                cx.Add(right);
                left = new SqlTypeExpr(cx.GetUid(), Qlx.NO, left, right, new BTree<long, object>(Domain.Kind, ab)); // leave name empty for now
                cx.Add(left);
            }
            var ns = left.names;
            if (ns.Count == 0)
                ns = left.names ?? Names.Empty;
            if (ns.Count > 0)
                left += (ObInfo._Names, ns);
            return left;
        } */
        /// <summary>
        /// we have just matched MATCH|WITH
        /// MatchStatement: Match {',' Match} [WhereClause] [[THEN] Statement].
        /// Match: PathPatternPrefix MatchPattern
        /// Paths accumulate from the sequence of Match for use in WhereClause
        /// </summary>
        /// <returns></returns>
        /// <exception cref="DBException"></exception>
        internal Executable ParseMatchStatement(BTree<long, object> m)
        {
            var olddefs = cx.defs; 
            var oldlocals = cx.bindings;
            var lp = LexLp();
            var flags = MatchStatement.Flags.None;
            Next();
            if (tok == Qlx.SCHEMA)
            {
                flags |= MatchStatement.Flags.Schema;
                Next();
            }
            // State M0
            BTree<long, (long, long)>? tg = null;
            if (Match(Qlx.TRUNCATING))
            {
                // State M1
                Next();
                // State M2
                Mustbe(Qlx.LPAREN);
                tg = ParseTruncation(m);
            }
            lxr.tgs = CTree<long, TGParam>.Empty;
            var pm = cx.parsingGQL;
            cx.parsingGQL = Context.ParsingGQL.Match;
            lxr.tgs = CTree<long, TGParam>.Empty;
            var (tgs, svgs) = ParseGraphPattern(m+(DBObject.Scope,lp));
            var xs = CTree<long, bool>.Empty;
            for (var b = svgs.First(); b != null; b = b.Next())
                if (cx.obs[b.value()] is GqlMatch ss)
                    for (var c = ss.matchPatterns.First(); c != null; c = c.Next())
                        if (cx.obs[c.value()] is MatchPattern sa)
                            for (var dd = sa.matchExps.First(); dd != null; dd = dd.Next())
                                if (dd.value() is long ep)
                                    xs += (ep, true);
            // state M18
            var (ers, ns) = BindingTable(cx, lp, tgs, svgs);
            m += ers.mem;
            m += (ObInfo._Names, ns);
            m += (MatchStatement.MatchFlags, flags);
            m += (MatchStatement.BindingTable, ers.defpos);
            m += (MatchStatement.GDefs, tgs);
            m += (DBObject._Domain, ers);
            if (Match(Qlx.WHERE) && ParseWhereClause(m) is CTree<long, bool> wh) // GQL-169
                m += (RowSet._Where, wh);
            cx.parsingGQL = Context.ParsingGQL.Yes;
            StartStatement();
            if (Match(Qlx.MATCH,Qlx.BEGIN,Qlx.SET,Qlx.Id,Qlx.CREATE,Qlx.INSERT))
            {
                m += (Procedure.Body, ParseStatement(m).defpos);
                m += (MatchStatement.BindingTable, ers.defpos);
            }
            var ms = new MatchStatement(cx, tg, tgs, svgs, m);
            cx.Add(ms);
            cx.parsingGQL = pm;
            ers += (BindingRowSet.Builder, ms.defpos);
            ers += (RowSet._Built, false);
            cx.Add(ers);
            cx.result = ers;
    /*        if (Match(Qlx.YIELD))
            {
                Next();
                var (ls, yd) = ParseSelectList(LexDp(), m);
                cx.result = (RowSet)cx.Add(ers + (DBObject._Domain, yd)
                    + (RowSet.RowOrder, yd));
            } */
            return ms;
        }
        internal static (BindingRowSet, Names) BindingTable(Context cx, long ap, CTree<long, TGParam> gs, CList<long> svgs)
        {
            var incoming = cx.result as RowSet ?? TrivialRowSet.Static;
            var rt = CTree<int,long>.Empty; // was incoming.rowType;
            var re = CTree<long, Domain>.Empty; // was incoming.representation;
            var ns = Names.Empty;
            var ds = CTree<long, Domain>.Empty;
            for (var a = svgs.First(); a != null; a = a.Next())
                if (cx.obs[a.value()] is GqlMatch gm)
                    for (var b = gm.matchPatterns.First(); b != null; b = b.Next())
                        if (cx.obs[b.value()] is MatchPattern ga)
                            for (var c = ga.matchExps.First(); c != null; c = c.Next())
                                if (cx.obs[c.value()] is GqlNode gn)
                                {
                                    ds += (gn.defpos, gn.domain);
                                    for (var d = gn.docValue.First(); d != null; d = d.Next())
                                        if (cx.obs[gn.domain.names[d.key()].Item2] is TableColumn tc
                                            && d.value() is QlValue q)
                                        {
                                            ds += (q.defpos, tc.domain);
                                            if (q.domain.kind==Qlx.CONTENT)
                                                cx.Add(q + (DBObject._Domain, tc.domain));
                                        }
                                }
            for (var b = gs.First(); b != null; b = b.Next())
                if (b.value() is TGParam g && g.value != "" && b.key()>=Transaction.Analysing
                    && !g.IsBound(cx))
                {
                    var dr = Domain.Char;
                    if (cx.obs[g.uid] is DBObject sn)
                    {
                        if (re.Contains(sn.defpos)) continue;
                        dr = (sn is Domain d) ? d : sn.domain;
                    }
                    var gp = g.uid;
                    if (g.type.HasFlag(TGParam.Type.Type))
                        dr = Domain.Char;
                    if (g.type.HasFlag(TGParam.Type.Group) && dr.kind!=Qlx.ARRAY)
                        dr = new Domain(-1L, Qlx.ARRAY, dr);
                    re += (gp, dr);
                    rt += ((int)rt.Count, gp);
                    if (g.value != null)
                        ns += (g.value,(ap,gp));
                }
            if (rt.Count == 0)
            {
                var rc = new SqlLiteral(cx.GetUid(), "Match", TBool.True);
                rt += ((int)rt.Count, rc.defpos);
                re += (rc.defpos, Domain.Bool);
            }
            var nd = ((rt==CTree<int,long>.Empty)?Domain.Row:new Domain(-1L, cx, Qlx.TABLE, re, rt, (int)rt.Count))
                + (ObInfo._Names, ns) +(MatchStatement.GDefs,gs);
            cx.names += ns;
            var ers = new BindingRowSet(cx, cx.GetUid(), nd);
            return ((BindingRowSet)cx.Add(ers), ns);
        }
        (int, int) ParseMatchQuantifier()
        {
            var mm = tok;
            Next();
            int l = 0, h = -1; // -1 indicates unbounded
            switch (mm)
            {
                case Qlx.QMARK: h = 1; break;
                case Qlx.TIMES: break;
                case Qlx.PLUS: l = 1; break;
                case Qlx.LBRACE:
                    if (lxr.val is TInt tl)
                        l = (int)tl.value;
                    Mustbe(Qlx.INTEGERLITERAL);
                    Mustbe(Qlx.COMMA);
                    if (lxr.val is TInt th)
                        h = (int)th.value;
                    if (tok == Qlx.INTEGERLITERAL)
                        Next();
                    Mustbe(Qlx.RBRACE);
                    break;
            }
            return (l, h);
        }
        /// <summary>
        /// GET option here is Pyrrho shortcut, needs third syntax for ViewDefinition
        /// ViewDefinition = id [ViewSpecification] AS (QueryExpression|GET) {TableMetadata} .
        /// ViewSpecification = Cols 
        ///       | OF id 
        ///       | OF '(' id Type {',' id Type} ')' .
        /// </summary>
        /// <returns>maybe a RowSet</returns>
        internal View? ParseViewDefinition(BTree<long,object> m)
        {
            var op = cx.parse;
            var lp = LexDp();
            var ap = LexLp();
            var sl = lxr.start;
            var id = (string?)m[ObInfo.Name];
            if (id == null)
            {
                Next();
                id = lxr.val.ToString();
                if (Match(Qlx.Id))
                {
                    Next();
                    if (cx.db.role.dbobjects.Contains(id) == true)
                        throw new DBException("42104", id);
                }
            }
            // CREATE VIEW always creates a new Compiled object,
            // whose keymap and datatype are recorded in the framing part.
            // For a normal view the keymap are QlInstances that refer to a derived tble
            // to be defined in the AS QueryStatement part of the syntax:
            // so that initially they will have the undefined Content datatype.
            // If it is a RestView the column datatypes are specified inline
            // and constitute a RestRowSet which will have a defining position.
            // In all cases there will be objects defined in the Framing: 
            // these accumulate naturally during parsing.
            // The usage of these framing objects is different:
            // normal views are always instanced, while restviews are not.
            Domain dm = Domain.TableType;
            cx.parse = ExecuteStatus.Compile;
            cx.defs = BTree<long, Names>.Empty;
            var ns = Names.Empty;
            var nl = BList<string>.Empty;
            var nst = cx.db.nextStmt;
            Table? us = null;  // Show the USING tble of a RestViewUsing
            var ts = BTree<long, ObInfo>.Empty;
            if (Match(Qlx.LPAREN))
            {
                Next();
                for (var i = 0; ; i++)
                {
                    var n = lxr.val.ToString();
                    var np = LexDp();
                    Mustbe(Qlx.Id);
                    ts += (np, new ObInfo(n));
                    ns += (n, (ap,np));
                    nl += n;
                    if (Mustbe(Qlx.COMMA, Qlx.RPAREN) == Qlx.RPAREN)
                        break;
                }
                cx.names = ns;
                m += (ObInfo._Names, ns);
                m += (View.NameList, nl);
            }
            else if (Match(Qlx.OF))
            {
                Next();
                lp = LexDp();
                sl = lxr.start;
                if (Match(Qlx.GRAPH)) // inline Graph def (RestView only)
                {
                    Next();
                    if (Match(Qlx.TYPE))
                        Next();
                    ParseCreateGraphType();
                }
                if (Match(Qlx.LPAREN)) // inline type def (RestView only)
                    dm = (Domain)cx.Add(ParseRowTypeSpec(new BTree<long,object>(Domain.Kind,Qlx.VIEW)));
                else
                {
                    var tn = lxr.val.ToString();
                    Mustbe(Qlx.Id);
                    dm = ((cx.db.role.dbobjects[tn] is long p) ? cx._Dom(p) : null) ??
                        throw new DBException("42119", tn, "").Mix();
                }
            }
            Mustbe(Qlx.AS);
            var rest = Match(Qlx.GET);
            RowSet? ur = null;
            Executable? cs = null;
            if (!rest)
            {
                cx.parse = ExecuteStatus.Compile;
                cs = ParseStatements(m);
                ur = cx.result as RowSet ?? throw new DBException("42000");
                if (ts != BTree<long, ObInfo>.Empty) // the view definition has explicit column names
                {
                    var ub = cx.result?.rowType.First();
                    for (var b = ts.First(); b != null && ub != null; b = b.Next(), ub = ub.Next())
                        if (ub.value() is long p && cx.obs[p] is QlValue v && b.value()?.name is string nn)
                        {
                            if (v.domain.kind == Qlx.CONTENT || v.defpos < 0) // can't simply use WellDefined
                                throw new DBException("42112", nn);
                            ns += (nn, (ap,p));
                        }
                }
                else
                    for (var b = ur.rowType.First(); b != null; b = b.Next())
                        if (b.value() is long p && cx.obs[p] is QlValue v && cx.NameFor(p) is string n)
                        {
                            if (v.domain.kind == Qlx.CONTENT || v.defpos < 0) // can't simply use WellDefined
                                throw new DBException("42112", n);
                            ns += (n, (ap,p));
                        }
                cx.Add(ur + (ObInfo._Names, ns) + (ObInfo.Name, ur.alias ?? ""));
                for (var b = cx.forReview.First(); b != null; b = b.Next())
                    if (cx.obs[b.key()] is QlValue k)
                        for (var c = b.value().First(); c != null; c = c.Next())
                            if (cx.obs[c.key()] is RowSet rs && rs is not SelectRowSet)
                                rs.Apply(new BTree<long, object>(RowSet._Where, new CTree<long, bool>(k.defpos, true)), cx);
                cx.parse = op;
            }
            else
            {
                Next();
                if (Match(Qlx.USING))
                {
                    Next();
                    ur = ParseTableReferenceItem(lp, m+(DBObject._Domain, Domain.TableType));
                    us = (Table?)cx.obs[ur.target] ?? throw new DBException("42107");
                }
            }
            PView? pv;
            if (rest)
            {
                if (us == null)
                    pv = new PRestView(id, dm, nst, cx.db.nextPos, cx);
                else
                    pv = new PRestView2(id, dm, nst,
                        ur ?? throw new PEException("PE2500"),
                        cx.db.nextPos, cx);
            }
            else
                pv = new PView(id, new string(lxr.input, sl, lxr.pos - sl),
                    ur??throw new DBException("42000"), nst, cx.db.nextPos, cx);
            pv.framing = new Framing(cx, nst+1);
            var vi = pv.infos[cx.role.defpos] ?? throw new DBException("42105").Add(Qlx.VIEW);
            pv.infos += (cx.role.defpos, vi + (ObInfo._Names, ns));
            var vw = (View)(cx.Add(pv) ?? throw new DBException("42105").Add(Qlx.VIEW));
            if (StartMetadata(Qlx.VIEW))
            {
                var (s,tm) = ParseMetadata(Qlx.VIEW,m);
                if (tm != null)
                    vw = (View)(cx.Add(new PMetadata(id, -1, vw, s,tm, nst, cx.db.nextPos, cx))
                        ??throw new DBException("42105"));
            }
            cx.result = null;
            cx.binding = CTree<long, TypedValue>.Empty;
            return (View)cx.Add(vw); // cs is null for PRestViews
        }
        /// <summary>
        /// Parse the Create ordering syntax:
        /// FOR Domain_id (EQUALS|ORDER FULL) BY (STATE|(MAP|RELATIVE) WITH Func_id)  
        /// </summary>
        private void ParseCreateOrdering()
        {
            Next();
            Mustbe(Qlx.FOR);
            var n = new Ident(this);
            Mustbe(Qlx.Id);
            Domain ut = ((cx.role.dbobjects[n.ident] is long p) ? cx._Ob(p) as Domain : null)
                ?? throw new DBException("42133", n).Mix();
            OrderCategory fl;
            if (Match(Qlx.EQUALS))
            {
                fl = OrderCategory.Equals;
                Next();
                Mustbe(Qlx.ONLY);
            }
            else
            {
                fl = OrderCategory.Full;
                Mustbe(Qlx.ORDER); Mustbe(Qlx.FULL);
            }
            Mustbe(Qlx.BY);
            Qlx smr = Mustbe(Qlx.STATE, Qlx.MAP, Qlx.RELATIVE);
            if (smr == Qlx.STATE)
            {
                fl |= OrderCategory.State;
                cx.Add(new Ordering(ut, -1L, fl, cx.db.nextPos, cx));
            }
            else
            {
                fl |= ((smr == Qlx.RELATIVE) ? OrderCategory.Relative : OrderCategory.Map);
                Mustbe(Qlx.WITH);
                var (fob, nf) = ParseObjectName();
                var func = fob as Procedure ?? throw new DBException("42000", "Adapter");
                if (smr == Qlx.RELATIVE && func.arity != 2)
                    throw new DBException("42154", nf).Mix();
                cx.Add(new Ordering(ut, func.defpos, fl, cx.db.nextPos, cx));
            }
        }
        /// <summary>
        /// Cols =		'('id { ',' id } ')'.
        /// </summary>
        /// <returns>a tree of Ident</returns>
        BList<Ident> ParseIDList()
        {
            bool b = (tok == Qlx.LPAREN);
            if (b)
                Next();
            var r = BList<Ident>.Empty;
            r += ParseIdent();
            while (tok == Qlx.COMMA)
            {
                Next();
                r += ParseIdent();
            }
            if (b)
                Mustbe(Qlx.RPAREN);
            return r;
        }
        /// <summary>
		/// Cols =		'('ColRef { ',' ColRef } ')'.
        /// </summary>
        /// <returns>a tree of coldefpos: returns null if input is (SELECT</returns>
		Domain? ParseColsList(Domain ob, Qlx s = Qlx.TABLE)
        {
            var r = BList<DBObject>.Empty;
            bool b = tok == Qlx.LPAREN;
            if (b)
                Next();
            if (tok == Qlx.SELECT)
                return null;
            r += ParseColRef(ob);
            while (tok == Qlx.COMMA)
            {
                Next();
                r += ParseColRef(ob);
            }
            if (b)
                Mustbe(Qlx.RPAREN);
            return new Domain(cx.GetUid(), cx, s, r, r.Length);
        }
        /// <summary>
        /// ColRef = id { '.' id } .
        /// </summary>
        /// <returns>+- seldefpos</returns>
        DBObject ParseColRef(DBObject ta)
        {
            if (tok == Qlx.PERIOD)
            {
                Next();
                var pn = lxr.val;
                Mustbe(Qlx.Id);
                var tb = ta as Table ?? throw new DBException("42162", pn).Mix();
                if (cx._Ob(tb.applicationPS) is not PeriodDef pd || pd.NameFor(cx) != pn.ToString())
                    throw new DBException("42162", pn).Mix();
                return (PeriodDef)cx.Add(pd);
            }
            var kt = Qlx.NO;
            if (Match(Qlx.FROM, Qlx.TO, Qlx.WITH))
            {
                kt = tok;
                Next();
            }
            // We will raise an exception if the column does not exist
            var id = new Ident(this);
            var p = ta.ColFor(cx, id.ident, kt);
            var tc = cx.obs[p] ?? cx._Ob(p) as DBObject ??
                throw new DBException("42112", id.ident).Mix();
            Mustbe(Qlx.Id);
            // We will construct paths as required for any later components
            while (tok == Qlx.DOTTOKEN)
            {
                Next();
                var pa = new Ident(this);
                Mustbe(Qlx.Id);
                if (tc is TableColumn c)
                    tc = new ColumnPath(pa.uid, pa.ident, c, cx.db); // returns a (child)TableColumn for non-documents
                long dm = -1;
                if (tok == Qlx.AS)
                {
                    Next();
                    tc = (TableColumn)tc.New(cx.GetUid(), tc.mem + ParseDataType().mem);
                }
                if (cx._Ob(ta.ColFor(cx, pa.ident)) is TableColumn cc
                    && cx.db is Transaction tr) // create a new path 
                    cx.Add(new PColumnPath(cc.defpos, pa.ToString(), dm, tr.nextPos, cx));
            }
            return cx.Add(tc);
        }
        /// <summary>
        /// id [UNDER id] AS Representation [ Method {',' Method} ] Metadata
		/// Representation = | StandardType 
        ///             | (' Member {',' Member }')' .
        /// </summary>
        void ParseTypeClause(BTree<long, object> m)
        {
            var lp = lxr.pos;
            var typename = new Ident(lxr.val.ToString(), cx.GetPos());
            var kind = (Qlx)(m[Domain.Kind] ?? Qlx.TABLE);
            var supers = CTree<Domain, bool>.Empty;
            UDType dt = Domain.TypeSpec;
            var op = cx.parse;
            if (cx.parse==ExecuteStatus.Obey)
                cx.parse = ExecuteStatus.Compile;
            var pp = cx.db.nextPos;
            if (cx.tr == null)
                throw new DBException("2F003");
            Mustbe(Qlx.Id);
            if (cx.role.dbobjects.Contains(typename.ident))
                throw new DBException("42104", typename.ident);
            if (Match(Qlx.UNDER))
                while (tok == Qlx.UNDER || tok == Qlx.COMMA) // COMMA is allowed for graph types
                {
                    Next();
                    var undername = new Ident(this);
                    if (!cx.role.dbobjects.Contains(undername.ident))
                        throw new DBException("42107", undername.ident);
                    Mustbe(Qlx.Id, Qlx.NUMERIC, Qlx.INTEGER, Qlx.CHAR, Qlx.REAL);
                    if ((cx.GetObject(undername.ident) ??
                        StandardDataType.Get(dt.kind) ??
                        throw cx.db.Exception("42119", undername).Pyrrho()) is Domain udm)
                    {
                        supers += ((udm as UDType)
                            ?? (UDType)cx.Add(dt.New(udm.defpos, udm.mem + (DBObject._Domain, udm))), true);
                        cx.names += udm.names ?? Names.Empty;
                        if (udm is EdgeType)
                            kind = Qlx.EDGETYPE;
                        if (udm is NodeType && kind != Qlx.EDGETYPE)
                            kind = Qlx.NODETYPE;
                    }
                }
            m += (Domain.Kind, kind);
            var tb = (Table)cx.Add(kind switch
            {
                Qlx.TABLE => new Table(cx.NewObject(), m),
                Qlx.NODETYPE => new NodeType(cx.NewObject(), m),
                Qlx.EDGETYPE => new EdgeType(cx.NewObject(), m),
                _ => new UDType(cx.NewObject(), m)
            });
            var ti = tb.infos[cx.role.defpos] ?? new ObInfo(typename.ident);
            if (cx.parse == ExecuteStatus.Obey || cx.parse == ExecuteStatus.Compile)
            {
                Physical pt = kind switch
                {
                    Qlx.TABLE => new PTable(typename.ident, Domain.TableType, cx.db.nextPos, cx),
                    Qlx.NODETYPE => new PNodeType(typename.ident, (NodeType)tb, supers, -1L, cx.db.nextPos, cx),
                    Qlx.EDGETYPE => new PEdgeType(typename.ident, (EdgeType)tb, supers, -1L, cx.db.nextPos, cx),
                    _ => new PType2(typename.ident, dt, supers, -1L, cx.db.nextPos, cx)
                }; 
                tb = (Table)(cx.Add(pt) ?? throw new DBException("42105").Add(Qlx.TABLE));
            }
            string si = "";
            TMetadata sm = TMetadata.Empty;
            m = m + (Domain.Kind, Qlx.TYPE) + (DBObject.Definer, cx.role.defpos) + (DBObject._Ident, typename)
                + (DBObject._Domain, dt) + (Domain.Under, supers) + (TableColumn._Table, tb.defpos);
            if (StartMetadata(Qlx.TYPE) || (tok == Qlx.AS && lxr.ch != '/' && lxr.ch != '.')) // catref)
            {
                if (tok == Qlx.AS)
                {
                    Next();
                    if (tok == Qlx.LPAREN)
                    {
                        Next();
                        for (; ; )
                        {
                            if (StartMetadata(Qlx.TABLE))
                            {
                                var (ss, mt) = ParseMetadata(Qlx.TABLE, m);
                                si += ss; sm += mt;
                            }
                            else
                                (si, sm, tb) = ParseColumnDefin(tb, si, sm);
                            if (Match(Qlx.COMMA))
                                Next();
                            else
                                break;
                        }
                        Mustbe(Qlx.RPAREN);
                    }
                }
                var mv = TMetadata.Empty;
                string st = "";
                var nst = cx.db.nextStmt;
                if (StartMetadata(Qlx.TYPE))
                {
                    while (StartMetadata(Qlx.TYPE))
                    {
                        var (ss, mu) = ParseMetadata(Qlx.TYPE, m);
                        st += ss; mv += mu;
                    }
                    var tr = (Transaction)cx.db;
                    tb = (Table)(cx.db.objects[tb.defpos] ?? throw new PEException("PE30961"));
                    if (mv.Contains(Qlx.NODETYPE) &&
                        tr.physicals[tb.defpos] is PType2 pt)
                    {
                        var ph = tr.physicals[tb.defpos];
                        mv -= Qlx.NODETYPE;
                        tb = new NodeType(tb.defpos, tb.mem + (Domain.Kind, Qlx.NODETYPE));
                        tb.AddNodeOrEdgeType(cx);
                        var np = new PNodeType(tb.name, pt, (UDType)tb, cx);
                        cx.db += (Transaction.Physicals, tr.physicals + (tb.defpos,np));
                        tb.Change(cx);
                    }
                    if (mv.Contains(Qlx.EDGETYPE) &&
                        tr.physicals[tb.defpos] is PType2 pu)
                    {
                        var ph = tr.physicals[tb.defpos];
                        mv -= Qlx.EDGETYPE;
                        tb = new EdgeType(tb.defpos, tb.mem + (Domain.Kind, Qlx.EDGETYPE));
                        tb.AddNodeOrEdgeType(cx);
                        var np = new PEdgeType(tb.name, pu, (UDType)tb, cx);
                        cx.db += (Transaction.Physicals, tr.physicals + (tb.defpos, np));
                        tb.Change(cx);
                    }
                    if (mv.md.Count == 0L)
                        mv = TMetadata.Empty;
                    if (mv != TMetadata.Empty)
                    {
                        tb = (Table)(cx.Add(new PMetadata(typename.ident, 0L, tb, st, mv, nst, cx.db.nextPos, cx))
                            ?? throw new PEException("PE070751"));
                        tb.Change(cx);
                    }
                    sm += mv;
                }
            }
            else if (tok == Qlx.MATCH)
            {
                var ma = ParseMatchStatement(BTree<long, object>.Empty);
                var mx = new Context(cx);
                ma._Obey(mx);
                if (mx.result is RowSet mr)
                    dt = new UDType(mr.defpos, mr.mem);
                mx.SlideDown();
            }
            else if (cx.role.dbobjects[lxr.val.ToString()] is long up && cx._Ob(up) is UDType tt)
            {
                Next();
                dt = tt;
                if (ParseWhereClause(m + (DBObject._Domain, dt)) is CTree<long, bool> w)
                    m += (RowSet._Where, w);
            }
            else
            {
                var d = ParseStandardDataType() ??
                    throw new DBException("42161", "StandardType", lxr.val.ToString()).Mix();
                if (d.kind != Qlx.Null)
                    dt = new UDType(d.defpos, d.mem);
            }
            if (cx._Ob(supers.First()?.key().defpos ?? -1L) is UDType ut)
            {
                if (((Transaction)cx.db).physicals[pp] is PType qt && dt.framing.obs.Count > 0)
                {
                    qt.framing = dt.framing;
                    cx.Add(qt);
                }
                tb = (UDType)(cx._Ob(pp) ?? Domain.TypeSpec);
            }
            (cx, var o) = tb.Add(cx, sm);
            tb = (Table)o;
            // Ensure the context is aware of everything so far and check for method headers
            cx.Add(tb);
            cx.db += tb;
            MethodModes();
            if (Match(Qlx.OVERRIDING, Qlx.INSTANCE, Qlx.STATIC, Qlx.CONSTRUCTOR, Qlx.METHOD))
            {
                cx.obs = ObTree.Empty;
                tb = ParseMethodHeader(tb) ?? throw new PEException("PE42140");
                while (tok == Qlx.COMMA)
                {
                    Next();
                    cx.obs = ObTree.Empty;
                    tb = ParseMethodHeader(tb) ?? throw new PEException("PE42141");
                }
            }
            cx.Add(tb);
            if (cx.parse!=ExecuteStatus.Obey)
                cx.db += (Executable)cx.Add(new Executable(cx, new string(lxr.input, lp, lxr.pos - lp)));
            cx.parse = op;
        }
        void ParseTypeMetadata(Ident typename, Table dt, BTree<long, object> m)
        {
            // ParseTypeMetadata is also used for the CREATE NODE syntax, which is
            // part of the DDL, and so any new properties added here are best prepared with
            // SqlValues/SqlLiterals instead of Domains/TableColumns.
            // We prepare a useful tree of all the keymap we know about in case their names
            // occur in the metadata.
            var ls = CTree<string, QlValue>.Empty;
            var st = lxr.start;
            var ap = LexLp();
            var nst = cx.db.nextStmt;
            var nn = Names.Empty;
            for (var b = dt.rowType.First(); b != null; b = b.Next())
                if (b.value() is long p && cx.obs[p] is TableColumn tc
                        && tc.infos[cx.role.defpos] is ObInfo ti && ti.name is string cn)
                {
                    ls += (cn, new SqlLiteral(p, cn, tc.domain.defaultValue, tc.domain));
                    nn += (cn, (ap,tc.defpos));
                }
            var (s,tm) = ParseMetadata(Qlx.TYPE,m+(TableColumn._Table,dt.defpos));
            (cx,var o) = cx.Add(cx._Ob(dt.defpos) ?? dt, tm);
            dt = (Table)o;
            if (tm.Contains(Qlx.NODETYPE))
            {
                dt = dt.Build(cx, null, 0L, typename.ident, ls);
                var pm = new PMetadata(typename.ident, -1L, dt,
                    new string(lxr.input, st, lxr.start - st), tm, nst, cx.db.nextPos, cx);
                cx.Add(pm);
            }
            var odt = dt;
            if (tm[Qlx.REFERENCES] is TSet ts) //Each entry in ts is a TConnector
            {
                var os = ts;
                var et = new UDType(LexLp(), typename.uid, typename.ident, dt,dt.mem,cx);
                // watch for an edge subtype
                TSet? sm = null;
                for (var b=dt.super.First();b!=null;b=b.Next())
                    if (b.key() is UDType be && be.colRefs.Count > 1L 
                        && be.infos[be.definer]?.metadata[Qlx.REFERENCES] is TSet bs)
                        if (sm == null) sm = bs; else sm += bs;
                for (var b = sm?.First(); b != null; b = b.Next())
                    if (b.Value() is TConnector sc)
                        for (var c = ts.First(); c != null; c = c.Next())
                            if (c.Value() is TConnector cc && cc.q == sc.q && cc.cn == sc.cn
                                && cx.db.objects[sc.cp] is TableColumn tc && cx.db.objects[tc.tabledefpos] is Table t 
                                && cc.cp==cx.db.nextPos && sm!=null)
                            {
                                ts -= cc;
                                ts += TConnector.New(cx,t,cc.q, cc.cn, cc.rd, sc.cp, sc.fk, "", cc.cm);
                            }
                if (ts!=os)
                    tm += (Qlx.REFERENCES, ts);
                if (sm != null)
                {
                    var pm = new PMetadata(typename.ident, -1L, et,
                        new string(lxr.input, st, lxr.start - st), tm, nst, cx.db.nextPos, cx);
                    cx.Add(pm);
                }
                (cx,var oo) = cx.Add(et, TMetadata.Empty + (Qlx.REFERENCES, ts));
                et = (UDType)oo;
           //     et = et.FixEdgeType(cx, typename, ts.tree);
                dt = et.Build(cx, null, 0L, typename.ident, ls);
            }
            if (((Transaction)cx.db).physicals[dt.defpos] is PType pt)
                pt.dataType = dt;
            cx.Add(dt);
        }
        /// <summary>
        /// Method =  	MethodType METHOD id '(' Parameters ')' [RETURNS Type] [FOR id].
        /// MethodType = 	[ OVERRIDING | INSTANCE | STATIC | CONSTRUCTOR ] .
        /// </summary>
        /// <returns>the methodname parse class</returns>
        MethodName ParseMethod(Domain? xp = null)
        {
            MethodName mn = new()
            {
                methodType = PMethod.MethodType.Instance
            };
            switch (tok)
            {
                case Qlx.OVERRIDING: Next(); mn.methodType = PMethod.MethodType.Overriding; break;
                case Qlx.INSTANCE: Next(); break;
                case Qlx.STATIC: Next(); mn.methodType = PMethod.MethodType.Static; break;
                case Qlx.CONSTRUCTOR: Next(); mn.methodType = PMethod.MethodType.Constructor; break;
            }
            Mustbe(Qlx.METHOD);
            mn.name = new Ident(lxr.val.ToString(), cx.db.nextPos);
            Mustbe(Qlx.Id);
            int st = lxr.start;
            var ap = LexLp();
            if (mn.name is not Ident nm)
                throw new DBException("42000", "Method name");
            mn.ins = ParseParameters(mn.name, xp);
            mn.mname = new Ident(nm.ident, nm.uid);
            for (var b = mn.ins.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    var pa = (FormalParameter?)cx.obs[p] ?? throw new PEException("PE1621");
                    cx.names += (mn.mname.ident, (ap,mn.mname.uid));
                }
            mn.retType = ParseReturnsClause(mn.mname);
            mn.signature = new string(lxr.input, st, lxr.start - st);
            if (tok == Qlx.FOR)
            {
                Next();
                var tname = new Ident(this);
                var ttok = tok;
                Mustbe(Qlx.Id, Qlx.NUMERIC, Qlx.CHAR, Qlx.INTEGER, Qlx.REAL);
                xp = (Domain?)cx._Ob(cx.role.dbobjects[tname.ident]) ??
                    StandardDataType.Get(ttok);
            }
            else if (mn.methodType == PMethod.MethodType.Constructor)
                xp = (Domain?)cx._Ob(cx.role.dbobjects[mn.name.ident]);
            mn.type = xp as UDType ?? throw new DBException("42000", "Constructor?").ISO();
            return mn;
        }
        /// <summary>
        /// Define a new method header (calls ParseMethod)
        /// </summary>
        /// <param name="xp">the UDTtype if we are creating a Type</param>
        /// <returns>maybe a type</returns>
		UDType? ParseMethodHeader(Domain? xp = null)
        {
            MethodName mn = ParseMethod(xp);
            if (mn.name is not Ident nm || mn.retType == null || mn.type == null)
                throw new DBException("42000", "Method header");
            var r = new PMethod(nm.ident, mn.ins,
                mn.retType, mn.methodType, mn.type, null,
                new Ident(mn.signature, nm.uid), cx.db.nextStmt, cx.db.nextPos, cx);
            cx.Add(r);
            return (xp is not null) ? (UDType?)cx._Ob(xp.defpos) : null;
        }
        /// <summary>
        /// Create a method body (called when parsing CREATE METHOD or ALTER METHOD)
        /// </summary>
        /// <returns>the executable</returns>
		void ParseMethodDefinition()
        {
            var op = cx.parse;
            cx.parse = ExecuteStatus.Compile;
            MethodName mn = ParseMethod(); // don't want to create new things for header
            if (mn.name is not Ident nm || mn.retType == null || mn.type == null)
                throw new DBException("42000", "Method def");
            var ut = mn.type;
            var oi = ut.infos[cx.role.defpos];
            var meth = cx._Ob(oi?.methodInfos[nm.ident]?[Database.Signature(mn.ins)] ?? -1L) as Method ??
    throw new DBException("42132", nm.ToString(), oi?.name ?? "??").Mix();
            var lp = LexDp();
            var ap = LexLp();
            int st = lxr.start;
            var nst = cx.db.nextStmt;
            cx.obs = ObTree.Empty;
            cx.Add(meth.framing); // for formals from meth
                                  //            var nst = meth.framing.obs.First()?.key()??cx.db.nextStmt
            cx.names = cx.anames;
            for (var b = meth.ins.First(); b != null; b = b.Next())
                if (b.value() is long p)
                {
                    var pa = (FormalParameter?)cx.obs[p] ?? throw new DBException("42000", "Method");
                    cx.Add(pa.name??"",ap,pa);
                }
            cx.Add(meth.names);
            cx.Add(nm.ident, nm.lp, meth);
            var tn = ut.names ?? Names.Empty;
            cx.Add(tn);
            cx.defs += (meth.defpos, tn + meth.names);
            cx.anames = cx.names;
            var oa = cx.anames;
            var od = cx.defs;
            var m = BTree<long, object>.Empty + (DBObject._Domain, mn.retType) +
                (NestedStatement.WfOK, true) + (Procedure.ProcBody, true);
            meth += (Procedure.Body,(ParseStatement(m)?? throw new DBException("42000", "MethodBody")).defpos);
            Ident ss = new(new string(lxr.input, st, lxr.start - st), lp);
            cx.parse = op;
            // we really should check the signature here
            var md = new Modify(meth.defpos, meth, ss, nst, cx.db.nextPos, cx);
            cx.Add(md);
            cx.defs = od;
            cx.anames = oa;
            cx.result = null;
            cx.binding = CTree<long, TypedValue>.Empty;
        }
        /// <summary>
        /// DomainDefinition = id [AS] StandardType [DEFAULT TypedValue] { CheckConstraint } Collate.
        /// </summary>
        /// <returns>A tree of Executable references</returns>
        void ParseDomainDefinition(BTree<long, object> m)
        {
            var colname = new Ident(this);
            Mustbe(Qlx.Id);
            if (tok == Qlx.AS && lxr.ch != '/' && lxr.ch != '.') // catref)
                Next();
            var type = ParseDataType();
            if (Match(Qlx.DEFAULT))
            {
                Next();
                int st = lxr.start;
                var dv = ParseSqlValue(m+(DBObject._Domain,type));
                var ds = new string(lxr.input, st, lxr.start - st);
                type = type + (Domain.Default, dv) + (Domain.DefaultString, ds);
            }
            PDomain pd;
            if (type.name != "")
                pd = new PDomain1(colname.ident, type, cx.db.nextPos, cx);
            else
                pd = new PDomain(colname.ident, type, cx.db.nextPos, cx);
            if (pd.dataType is Table td)
                while (Match(Qlx.NOT, Qlx.CONSTRAINT, Qlx.CHECK))
                    ParseCheckConstraint(td);
            if (Match(Qlx.COLLATE))
                pd.domain += (Domain.Culture, new CultureInfo(ParseCollate()));
            cx.Add(pd);
        }
        /// <summary>
        /// Parse a collation indication
        /// </summary>
        /// <returns>The collation name</returns>
        string ParseCollate()
        {
            Next();
            var collate = lxr.val;
            Mustbe(Qlx.Id);
            return collate.ToString();
        }
        /// <summary>
        /// CheckConstraint = [ CONSTRAINT id ] CHECK '(' [XMLOption] QlValue ')' .
        /// </summary>
        /// <param name="pd">the domain</param>
        /// <returns>the PCheck object resulting from the parse</returns>
        PCheck? ParseCheckConstraint(Table tb, TableColumn? tc=null)
        {
            var oc = cx.parse;
            cx.parse = ExecuteStatus.Compile;
            var o = new Ident(this);
            Ident n;
            if (Match(Qlx.CONSTRAINT))
            {
                Next();
                n = o;
                Mustbe(Qlx.Id);
                Mustbe(Qlx.CHECK);
            }
            else
                n = new Ident("",o.uid);
            var st = lxr.start;
            Mustbe(Qlx.LPAREN);
            var nst = cx.db.nextStmt;
            var se = ParseSqlValue(new BTree<long,object>(DBObject._Domain, Domain.Bool)
                +(TableColumn._Table,tb.defpos));
            Mustbe(Qlx.RPAREN);
            var cs = new string(lxr.input, st, lxr.start - st);
            var pc = (tc!=null)?
                new PCheck2(tb,tc,n.ident,se,cs, nst, cx.db.nextPos, cx):
                new PCheck(tb, n.ident, se, cs, nst, cx.db.nextPos, cx);
            cx.parse = oc;
            return pc;
        }

        /// <summary>
        /// id TableContents [UriType] [Classification] [Enforcement] {Metadata} 
        /// </summary>
        /// <returns>A table</returns>
        Executable ParseCreateTable(int lp)
        {
            var r = Executable.Empty;
            var nst = cx.db.nextStmt;
            var name = new Ident(this);
            Mustbe(Qlx.Id);
            if (cx.db.ownerRole.dbobjects.Contains(name.ident) || cx.role.dbobjects.Contains(name.ident))
                throw new DBException("42104", name);
            string si = "";
            TMetadata sm = TMetadata.Empty;
            Mustbe(Qlx.LPAREN);
            var m = BTree<long, object>.Empty;
            var tb = new Table(cx.NewObject(),m);
            var op = cx.db.nextPos;
            if (cx.parse == ExecuteStatus.Obey)
            {
                var pt = new PTable(name.ident, Domain.TableType, tb.defpos, cx);
                tb = (Table)(cx.Add(pt) ?? throw new DBException("42105").Add(Qlx.TABLE));
                var ti = tb.infos[cx.role.defpos] ?? new ObInfo(name.ident);
                m += (TableColumn._Table, tb.defpos);
            }
            for (; ; )
            {
                if (StartMetadata(Qlx.TABLE))
                {
                    var (st, mt) = ParseMetadata(Qlx.TABLE,m);
                    si += st; sm += mt;
                }
                else
                    (si,sm,tb) = ParseColumnDefin(tb,si,sm);
                if (Match(Qlx.COMMA))
                    Next();
                else
                    break;
            }
            Mustbe(Qlx.RPAREN);
            if (StartMetadata(Qlx.TABLE))
            {
                var (s, md) = ParseMetadata(Qlx.TABLE,m);
                si += s; sm += md;
            }
            if (cx.parse==ExecuteStatus.Obey)
            {
                tb = (Table)(cx.db.objects[tb.defpos] ?? throw new PEException("PE47812"));
                tb = (Table)tb.Add(cx, sm).Item2;
                // ensure that reference columns added by foreign key metadata are not part of the display
                if (tb.infos[cx.role.defpos]?.metadata[Qlx.TRIM] is TSet hs) // of TInt
                {
                    var rt = CTree<int, long>.Empty;
                    var j = 0;
                    for (var b = tb.rowType.First(); b != null; b = b.Next())
                    {
                        var p = b.value();
                        if (!hs.Contains(new TInt(p)))
                            rt += (j++, p);
                    }
                    tb += (Domain.Display, j);
                    for (var b = hs.First(); b != null; b = b.Next())
                        rt += (j++, b.Value().ToLong() ?? -1L);
                    tb += (Domain.RowType, rt);
                    cx.Add(tb);
                    cx.db += tb;
                    tb = (Table)(cx.db.objects[tb.defpos] ?? throw new DBException("42105"));
                }
            }
            else
                cx.db += r= (Executable)cx.Add(new Executable(cx,new string(lxr.input, lp, lxr.pos - lp)));
            // Embedded domain definitions in CreateTable need to be persisted even if there are no records yet
            var tr = (Transaction)cx.db;
            for (var b = op; b < cx.db.nextPos; b++)
                if (tr.physicals[b] is PDomain pd)
                {
                    pd.ifNeeded = false;
                    tr += (Transaction.Physicals,tr.physicals+(pd.ppos,pd));
                }
            cx.db = tr;
            return r;
        }
        DBObject ParseClassification(DBObject ob)
        {
            var lv = MustBeLevel();
            var pc = new Classify(ob.defpos, lv, cx.db.nextPos, cx.db);
            ob = cx.Add(pc) ?? throw new DBException("42105").Add(Qlx.SECURITY);
            return ob;
        }
        /// <summary>
        /// Enforcement = SCOPE [READ] [INSERT] [UPDATE] [DELETE]
        /// </summary>
        /// <returns></returns>
        Table ParseEnforcement(Table tb)
        {
            if (cx.db is null || cx.db.user is null || cx.db.user.defpos != cx.db.owner)
                throw new DBException("42105").Add(Qlx.ENFORCED);
            Mustbe(Qlx.SCOPE);
            Grant.Privilege r = Grant.Privilege.NoPrivilege;
            while (Match(Qlx.READ, Qlx.INSERT, Qlx.UPDATE, Qlx.DELETE))
            {
                switch (tok)
                {
                    case Qlx.READ: r |= Grant.Privilege.Select; break;
                    case Qlx.INSERT: r |= Grant.Privilege.Insert; break;
                    case Qlx.UPDATE: r |= Grant.Privilege.Update; break;
                    case Qlx.DELETE: r |= Grant.Privilege.Delete; break;
                }
                Next();
            }
            var pe = new Enforcement(tb, r, cx.db.nextPos, cx.db);
            tb = (Table)(cx.Add(pe) ?? throw new DBException("42105").Add(Qlx.ENFORCED));
            return tb;
        }

        /// <summary>
        /// Parse the tble versioning clause:
        /// (SYSTEM|APPLICATION) VERSIONING
        /// </summary>
        /// <param name="ta">the tble</param>
        /// <param name="drop">whether we are dropping an existing versioning</param>
        /// <returns>the updated Table object</returns>
        private Table ParseVersioningClause(Table tb, bool drop)
        {
            Next();
            var sa = tok;
            Mustbe(Qlx.SYSTEM, Qlx.APPLICATION);
            var tr = cx.db as Transaction ?? throw new DBException("2F003");
            var pi = tb.FindPrimaryIndex(cx) ?? throw new DBException("42000", "PrimaryIndex");
            if (drop)
            {
                Physical? ph = null;
                for (var e = tb.indexes.First(); e != null; e = e.Next())
                    for (var c = e.value().First(); c != null; c = c.Next())
                        if (cx._Ob(c.key()) is Level3.Index px &&
                                    px.tabledefpos == tb.defpos)
                            ph = new Drop(px.defpos, tr.nextPos, tr);
                if (sa == Qlx.SYSTEM && cx._Ob(tb.systemPS) is PeriodDef pd)
                    ph = new Drop(pd.defpos, tr.nextPos, tr);
                Mustbe(Qlx.VERSIONING);
                if (ph is not null)
                    tb = (Table)(cx.Add(ph) ?? throw new DBException("42105").Add(Qlx.TABLE));
                return tb;
            }
            var ti = tb.infos[cx.role.defpos];
            if (ti == null || sa == Qlx.APPLICATION)
                throw new DBException("42164", tb.NameFor(cx)).Mix();
            pi = (Level3.Index)(cx.Add(new PIndex("", tb, pi.keys.rowType, 0, tr.nextPos, tr))
                ?? throw new DBException("42105").Add(Qlx.PRIMARY));
            Mustbe(Qlx.VERSIONING);
            var ixs = tb.indexes;
            var iks = ixs[pi.keys.rowType] ?? CTree<long, bool>.Empty;
            iks += (pi.defpos, true);
            ixs += (pi.keys.rowType, iks);
            return (Table)cx.Add(tb + (Table.Indexes, tb.indexes + ixs));
        }
        /// <summary>
        /// TablePeriodDefinition = PERIOD FOR PeriodName '(' id, id ')' .
        /// PeriodName = SYSTEM_TIME | id .
        /// </summary>
        /// <returns>the TablePeriodDefinition</returns>
        TablePeriodDefinition ParseTablePeriodDefinition()
        {
            var r = new TablePeriodDefinition();
            Next();
            Mustbe(Qlx.FOR);
            if (Match(Qlx.SYSTEM_TIME))
                Next();
            else
            {
                r.periodname = new Ident(this);
                Mustbe(Qlx.Id);
                r.pkind = Qlx.APPLICATION;
            }
            Mustbe(Qlx.LPAREN);
            r.col1 = ParseIdent();
            Mustbe(Qlx.COMMA);
            r.col2 = ParseIdent();
            Mustbe(Qlx.RPAREN);
            return r;
        }

        /// <summary>
		/// ColumnDefinition = id Type [DEFAULT TypedValue] {ColumnConstraint|CheckConstraint} Collate {Metadata}
		/// |	id Type GENERATED ALWAYS AS '('Value')'
        /// |   id Type GENERATED ALWAYS AS ROW (START|NEXT|END).
        /// Type = ...|	Type ARRAY
        /// |	Type MULTISET 
        /// |   Type SET
        /// |   Type LIST
        /// </summary>
        /// <param name="tb">the table</param>
        /// <returns>the updated table</returns>
        (string,TMetadata,Table) ParseColumnDefin(Table tb,string s,TMetadata d)
        {
            var type = Domain.Null;
            var dom = Domain.Null;
            var nst = cx.db.nextStmt;
            var lp = lxr.pos;
            if (Match(Qlx.COLUMN))
                Next();
            var colname = new Ident(this);
            var cp = colname.uid;
            Mustbe(Qlx.Id);
            Match(Qlx.NUMERIC,Qlx.REF,Qlx.REFERENCES, Qlx.DOCUMENT); // backward compatibility: GQL does not know about NUMERIC
            if (StartDataType())
              type = ParseDataType();
            else if (tok == Qlx.Id)
            {
                var op = cx.db.role.dbobjects[new Ident(this).ident];
                type = cx._Ob(op) as Domain
                    ?? throw new DBException("42119", lxr.val.ToString());
                Next();
            }
            dom = Domain.FindOrCreateDomain(cx, type);
            d -= Qlx.DEFAULT;
            var m = BTree<long, object>.Empty + (TableColumn._Table, tb.defpos) +
                (DBObject._Domain, dom) + (ObInfo.Name,colname.ident);
            var tc = (TableColumn)cx.Add(new TableColumn(cx.NewObject(),m));
            tb += (Domain.Representation, tb.representation + (tc.defpos, dom));
            m += (DBObject.Defpos, tc.defpos);
            StartMetadata(Qlx.COLUMN);
            var (cms, cmd) = ParseMetadata(Qlx.COLUMN,m);
            if (dom.kind == Qlx.Null // handle domain-less REFERENCES case
                && (cx.db.objects[tb.defpos] as DBObject)?.infos[cx.role.defpos]?.metadata is TMetadata cm)
            {
                if (cm[Qlx.REFERENCES].First()?.Value() is TConnector cc)
                {
                    dom = cc.rd;
                    cmd += (Qlx.ACTION, cm[Qlx.ACTION]);
                }
            }
            if (Match(Qlx.ARRAY, Qlx.SET, Qlx.MULTISET, Qlx.LIST))
            {
                dom = Domain.FindOrCreateDomain(cx,new Domain(-1L, tok, type) + (Domain.Element, dom));
                Next();
            } 
            if (cx.parse == ExecuteStatus.Obey || cx.parse == ExecuteStatus.Compile)
            {
                var pc = new PColumn3(tb, colname.ident, dom, cms, cmd, nst, tc.defpos, cx);
                tb = (Table)(cx.Add(pc) ?? throw new DBException("42105"));
                tc = (TableColumn)(cx.db.objects[pc.defpos] ?? throw new PEException("PE50100"));
            }
            tc += (ObInfo._Metadata, cmd);
            if (dom == null)
                throw new DBException("42120", colname.ident);
            var (tms, tmd) = ParseMetadata(Qlx.TABLE,m+(TableColumn._Table,tb.defpos));
            tc = cx.db.objects[tc.defpos] as TableColumn ?? throw new PEException("PE67382");
            if (cx.parse == ExecuteStatus.Obey|| cx.parse==ExecuteStatus.Compile)
            {
                if (tmd != TMetadata.Empty)
                {
                    var tm = (TMetadata)(tb.mem[ObInfo._Metadata] ?? TMetadata.Empty);
                    tb += (ObInfo._Metadata, tm + tmd);
                }
            }
            cx.db += tc;
            return (s+cms,d+cmd,tb);
        }
        /// <summary>
        /// Detect start of TableMetadata or ColumnMetatdata
        /// TableMetadata = ENTITY | PIE | HISTGORAM | LEGEND | LINE | POINTS | REFERRED |string | iri
        /// ColumnMetadata = ATTRIBUTE | X | Y | CAPTION |string | iri | REFERS
        /// </summary>
        /// <param name="kind">the kind of object</param>
        /// <returns>wheteher metadata follows</returns>
        bool StartMetadata(Qlx kind)
        {
            switch (kind)
            {
                case Qlx.TABLE:
                    return Match(Qlx.ENTITY, Qlx.PIE, Qlx.HISTOGRAM, Qlx.LEGEND, Qlx.LINE,
                    Qlx.NODE, Qlx.VERTEX, Qlx.POINTS, Qlx.DROP, Qlx.JSON, Qlx.CSV, Qlx.CHARLITERAL,
                    Qlx.ETAG, Qlx.SECURITY, Qlx.PRIMARY,Qlx.UNIQUE,Qlx.CHECK, Qlx.REFERENCES, 
                    Qlx.FOREIGN, Qlx.CARDINALITY, Qlx.CONNECTING, Qlx.NODETYPE);
                case Qlx.COLUMN:
                    return Match(Qlx.ARROW,Qlx.ATTRIBUTE, Qlx.X, Qlx.Y, Qlx.CAPTION, Qlx.DROP, Qlx.NOT,
                    Qlx.CHARLITERAL, Qlx.SECURITY, Qlx.MULTIPLICITY, Qlx.OPTIONAL, Qlx.REFERENCES,
                    Qlx.PRIMARY, Qlx.UNIQUE,
                    Qlx.COLLATE, Qlx.DEFAULT, Qlx.GENERATED, Qlx.CARDINALITY);
                case Qlx.CONNECTING:
                    return Match(Qlx.CARDINALITY, Qlx.OPTIONAL, Qlx.MULTIPLICITY);
                case Qlx.FUNCTION:
                    return Match(Qlx.ENTITY, Qlx.PIE, Qlx.HISTOGRAM, Qlx.LEGEND,
                    Qlx.LINE, Qlx.POINTS, Qlx.DROP, Qlx.JSON, Qlx.CSV, Qlx.INVERTS, Qlx.MONOTONIC);
                case Qlx.VIEW:
                    return Match(Qlx.ENTITY, Qlx.URL, Qlx.MIME, Qlx.SQLAGENT, Qlx.USER,
                    Qlx.CHARLITERAL, Qlx.ETAG, Qlx.MILLI);
                case Qlx.TYPE:
                    return Match(Qlx.PREFIX, Qlx.SUFFIX, Qlx.NODETYPE, Qlx.EDGETYPE, Qlx.SCHEMA,
                    Qlx.SENSITIVE, Qlx.CARDINALITY, Qlx.CONNECTING);
                case Qlx.ANY:
                    Match(Qlx.DESC, Qlx.URL, Qlx.MIME, Qlx.SQLAGENT, Qlx.USER, Qlx.DEFAULT, Qlx.EDGETYPE,
                        Qlx.ENTITY, Qlx.PIE, Qlx.HISTOGRAM, Qlx.LEGEND, Qlx.LINE, Qlx.POINTS, 
                        Qlx.ETAG, Qlx.ATTRIBUTE, Qlx.X, Qlx.Y, Qlx.CAPTION, Qlx.JSON, Qlx.CSV,
                        Qlx.INVERTS, Qlx.MONOTONIC, Qlx.PREFIX, Qlx.SUFFIX, Qlx.OPTIONAL, Qlx.CARDINALITY,
                        Qlx.MINVALUE, Qlx.MAXVALUE,
                        Qlx.CONNECTING, Qlx.NODETYPE, Qlx.ACTION, Qlx.REFERENCING, Qlx.NAME);
                    return !Match(Qlx.EOF, Qlx.RPAREN, Qlx.COMMA, Qlx.RBRACK, Qlx.RBRACE);
                default: return Match(Qlx.CHARLITERAL);
            }
        }
        internal TMetadata ParseMetadata(string s, int off, Qlx kind, BTree<long, object> m)
        {
            lxr = new Lexer(cx, s, off);
            return ParseMetadata(kind,m).Item2;
        }
        /// <summary>
        /// Parse ([ADD]|DROP) Metadata
        /// </summary>
        /// <param name="tr">the database</param>
        /// <param name="ob">the object the metadata is for</param>
        internal (string,TMetadata) ParseMetadata(Qlx kind, BTree<long, object> m)
        {
            var drop = false;
            var md = m[ObInfo._Metadata]as TMetadata??TMetadata.Empty;
            if (Match(Qlx.ADD, Qlx.DROP))
            {
                drop = tok == Qlx.DROP;
                Next();
            }
            TypedValue ds = TNull.Value;
            TypedValue iri = TNull.Value;
            TList? graph = null;
            var st = lxr.start;
            long iv = -1;
            var lp = Match(Qlx.LPAREN,Qlx.LBRACE);
            if (lp)
                Next();
            while (StartMetadata(kind))
            {
                var o = lxr.val;
                switch (tok)
                {
                    case Qlx.CHARLITERAL:
                        ds = drop ? new TChar("") : o;
                        Next();
                        break;
                    case Qlx.MINVALUE:
                    case Qlx.MAXVALUE:
                        {
                            var k = tok;
                            Next();
                            if (Match(Qlx.EQL, Qlx.COLON))
                                Next();
                            var v = lxr.val;
                            if (Match(Qlx.TIMES))
                                v = new TInt(0);
                            Mustbe(Qlx.TIMES,Qlx.INTEGERLITERAL);
                            md += (k, v);
                            break;
                        }
                    case Qlx.INVERTS:
                    case Qlx.REFERENCING:
                        {
                            Next();
                            if (Match(Qlx.EQL, Qlx.COLON))
                                Next();
                            var x = cx.GetObject(o.ToString()) ??
                                throw new DBException("42108", lxr.val.ToString()).Pyrrho();
                            iv = x.defpos;
                            break;
                        }
                    case Qlx.COLLATE:
                        {
                            Next();
                            md += (Qlx.COLLATE, lxr.val);
                            Mustbe(Qlx.Id);
                            break;
                        }
                    case Qlx.DESC:
                    case Qlx.URL:
                    case Qlx.NAME:
                        {
                            if (drop)
                                break;
                            var t = tok;
                            Next();
                            if (tok == Qlx.EQL)
                                Next();
                            if (tok == Qlx.CHARLITERAL)
                                md += (t, lxr.val);
                            break;
                        }
                    case Qlx.HISTOGRAM:
                    case Qlx.LINE:
                    case Qlx.PIE:
                    case Qlx.POINTS:
                        {
                            if (drop)
                                o = new TChar("");
                            md += (tok, o);
                            Next();
                            if (tok == Qlx.LPAREN)
                            {
                                Next();
                                md += (Qlx.X, lxr.val);
                                Mustbe(Qlx.Id);
                                Mustbe(Qlx.COMMA);
                                md += (Qlx.Y, lxr.val);
                                Mustbe(Qlx.Id);
                                Mustbe(Qlx.RPAREN);
                            }
                            else
                                continue;
                            break;
                        }
                    case Qlx.NOT:
                        {
                            Next();
                            Mustbe(Qlx.NULL);
                            md += (Qlx.OPTIONAL, TBool.False);
                            break;
                        }
                    case Qlx.OPTIONAL:
                        {
                            md += (Qlx.OPTIONAL, TBool.True);
                            Next();
                            break;
                        }
                    case Qlx.VERTEX:
                    case Qlx.NODE:
                        {
                            md += (tok, o);
                            Next();
                            break;
                        }
                    case Qlx.ARROW:
                        {
                            Next();
                            md += (Mustbe(Qlx.TO, Qlx.FROM, Qlx.WITH),TBool.True);
                            break;
                        }
                    case Qlx.PREFIX:
                    case Qlx.SUFFIX:
                        {
                            var tk = tok;
                            Next();
                            if (drop)
                                o = new TChar("");
                            else
                            {
                                o = lxr.val;
                                Mustbe(Qlx.Id);
                            }
                            md += (tk, o);
                            break;
                        }
                    // NODETYPE ['(' Identity_id ')']
                    // + NODETYPE  + NODE=id
                    case Qlx.NODETYPE:
                        {
                            md += (tok, o);
                            Next();
                            if (tok == Qlx.LPAREN)
                            {
                                Next();
                                var id = lxr.val;
                                Mustbe(Qlx.Id);
                                md += (Qlx.NODE, id);
                                if (Match(Qlx.CHARACTER, Qlx.CHAR, Qlx.VARCHAR, Qlx.STRING))
                                {
                                    Next();
                                    md += (Qlx.CHAR, TChar.Empty);
                                }
                                Mustbe(Qlx.RPAREN);
                            }
                            break;
                        }
                    // EDGETYPE '(' Connections ')'
                    // Connections= [FROM Connectors][WITH Connectors][TO Connectors]
                    // Connectors= Connector {,Connector}
                    // Connector= [id'=']Type_id{'|'Type_id}[SET]Metadata
                    case Qlx.CONNECTING:
                    case Qlx.EDGETYPE:
                        {
                            Next();
                            var tb = cx._Ob((long)(m[TableColumn._Table] ?? m[DBObject.Defpos] ?? -1L)) as Table;
                            if (tb is not Table dt)
                                throw new PEException("PE50731");
                            var cl = (dt.infos[cx.role.defpos]?.metadata[Qlx.REFERENCES] as TSet) ?? new TSet(Domain.ConnectorSet);
                            var fc = 0;
                            var ac = 0;
                            var wc = 0;
                            if (tok == Qlx.LPAREN)
                            {
                                Next();
                                if (Match(Qlx.Id)) // old syntax
                                {
                                    (tb,cl) = ParseConnector(tb,cl,Qlx.FROM,++fc);
                                    Mustbe(Qlx.COMMA,Qlx.TO,Qlx.ARROWR);
                                    (tb, cl) = ParseConnector(tb,cl, Qlx.TO,++ac);
                                }
                                else while (!Match(Qlx.RPAREN))
                                {
                                    if (Match(Qlx.COMMA))
                                        Next();
                                    if (!Match(Qlx.FROM, Qlx.TO, Qlx.WITH))
                                        throw new DBException("42161", "identifier,FROM,TO,WITH", tok);
                                    if (Match(Qlx.FROM))
                                    {
                                        Next();
                                        (tb, cl) = ParseConnector(tb,cl, Qlx.FROM,++fc);
                                        while (Match(Qlx.COMMA))
                                        {
                                            Next();
                                            (tb, cl) = ParseConnector(tb,cl, Qlx.FROM,++fc);
                                        }
                                    }
                                    if (Match(Qlx.WITH))
                                    {
                                        Next();
                                        (tb, cl) = ParseConnector(tb,cl, Qlx.WITH,++wc);
                                        while (Match(Qlx.COMMA))
                                        {
                                            Next();
                                            (tb, cl) = ParseConnector(tb,cl, Qlx.WITH,++wc);
                                        }
                                    }
                                    if (Match(Qlx.TO, Qlx.COMMA))
                                    {
                                        Next();
                                        (tb, cl) = ParseConnector(tb,cl, Qlx.TO, ++ac);
                                        while (Match(Qlx.COMMA))
                                        {
                                            Next();
                                            (tb, cl) = ParseConnector(tb, cl, Qlx.TO, +ac);
                                        }
                                    }
                                }
                            }
                            cx.Add(tb);
                            cx.db += tb;
                            Mustbe(Qlx.RPAREN);
                            md += (Qlx.REFERENCES, cl);
                            md += (Qlx.EDGETYPE, TBool.True);
                            break;
                        }
                    case Qlx.FOR:
                        {
                            graph = new TList(Domain.Int);
                            Next();
                            (_, var fg, _) = ParseMatchExp(CList<long>.Empty, null, CTree<long, TGParam>.Empty, -1L, Qlx.NO, m);
                            for (var b = fg.First(); b != null; b = b.Next())
                                graph += new TInt(b.value());
                            goto case Qlx.REQUIRE;
                        }
                    case Qlx.REQUIRE:
                        {
                            Mustbe(Qlx.REQUIRE);
                            graph ??= new TList(Domain.Int);
                            if (Match(Qlx.LPAREN))
                            {
                                graph += new TInt(ParseVarOrColumn(m).defpos);
                                while (Match(Qlx.COMMA))
                                {
                                    Next();
                                    graph += new TInt(ParseVarOrColumn(m).defpos);
                                }
                                Mustbe(Qlx.RPAREN);
                            } else
                                graph += new TInt(ParseVarOrColumn(m).defpos);
                            md += (Qlx.REQUIRE, graph);
                            break;
                        }
                    case Qlx.CARDINALITY:
                        {
                            Next();
                            var lb = false;
                            if (lb = Match(Qlx.LPAREN))
                                Next();
                            var lw = lxr.val;
                            Mustbe(Qlx.INTEGERLITERAL);
                            md += (Qlx.MIN, lw);
                            if (Match(Qlx.TO,Qlx.DOUBLEPERIOD))
                            {
                                Next();
                                lw = lxr.val;
                                Mustbe(Qlx.INTEGERLITERAL, Qlx.TIMES, Qlx.NULL);
                                md += (Qlx.MAX, lw);
                            }
                            if (lb)
                                Mustbe(Qlx.RPAREN);
                            break;
                        }
                    case Qlx.MULTIPLICITY:
                        {
                            Next();
                            var lb = false;
                            if (lb = Match(Qlx.LPAREN))
                                Next();
                            var lw = lxr.val;
                            Mustbe(Qlx.INTEGERLITERAL);
                            md += (Qlx.MINVALUE, lw);
                            if (Match(Qlx.TO,Qlx.DOUBLEPERIOD))
                            {
                                Next();
                                lw = lxr.val;
                                if (lw == TNull.Value)
                                    lw = new TChar("*");
                                Mustbe(Qlx.INTEGERLITERAL, Qlx.TIMES, Qlx.NULL);
                                md += (Qlx.MAXVALUE, lw);
                            }
                            Match(Qlx.TO, Qlx.FROM, Qlx.WITH);
                            if (lb)
                                Mustbe(Qlx.RPAREN);
                            break;
                        }
                    case Qlx.CHECK:
                    case Qlx.UNIQUE:
                    case Qlx.PRIMARY:
                    case Qlx.FOREIGN:
                    case Qlx.REFERENCES:
                    case Qlx.CONSTRAINT:
                        {
                            var tc = cx.obs[(long)(m[DBObject.Defpos] ?? -1L)] as TableColumn;
                            if (tc != null && Match(Qlx.FOREIGN))
                                throw new DBException("42161", Qlx.REFERENCES, Qlx.FOREIGN);
                            var cn = (m[ObInfo.Name] is string s) ? new TChar(s) : null;
                            var gq = m[DBObject.Gql] as GQL?;
                            drop = (gq is GQL gQL) && gQL == GQL.DropStatement;
                            if (cx._Ob((long)(m[TableColumn._Table] ?? -1L)) is Table tb)
                            {
                                var x = ConstraintDefinition(tb, tc, drop);
                                if (x is Table)
                                    tb = (Table)x;
                            }
                            // don't add these to TMetadata: they are structural integrity constraints
                            else
                                throw new PEException("PE40101");
                            break;
                        }
                    case Qlx.DEFAULT:
                        {
                            Next();
                            int dd = lxr.start;
                            var g = Generation.Default;
                            var gs = lxr.start;
                            var oc = cx.parse;
                            cx.parse = ExecuteStatus.Compile;
                            var nst = cx.db.nextStmt;
                            if (cx._Ob((long)(m[DBObject.Defpos] ?? -1L)) is TableColumn tc
                                && cx._Ob(tc.tabledefpos) is Table tb)
                            for (var b = tb.rowType.First(); b != null; b = b.Next())
                                if (b.value() is long p && cx.db.objects[p] is TableColumn c)
                                {
                                    var nm = c.NameFor(cx) ?? "";
                                        var dp = cx.GetUid();
                                        var ni = new Ident(nm, dp);
                                        QlValue rv = (c.domain.kind==Qlx.REF 
                                            && c.domain.elType is Table dm) ?
                                                new GqlNode(ni, new BList<Ident>(ni), cx,
                                                CTree<string, QlValue>.Empty,
                                                CTree<long, TGParam>.Empty, dm)
                                                : new QlInstance(0L, dp, cx, nm, -1L, c.defpos);
                                        cx.Add(rv);
                                    cx.Add(nm, 0L, rv);
                                }
                            var sv = (QlValue)cx.Add(ParseSqlValue(m));
                            cx.Add(sv);
                            md += (Qlx.VALUE, new TInt(sv.defpos));
                            md += (Qlx.DEFAULT, new TChar(new string(lxr.input, dd, lxr.pos - dd)));
                            md += (Qlx.GENERATED, new TInt((int)g));
                            cx.parse = oc;
                            break;
                        }
                        // Qlx.GENERATED=>Generation enum
                    case Qlx.GENERATED:
                        {
                            Next();
                            Mustbe(Qlx.ALWAYS);
                            Mustbe(Qlx.AS);
                            var g = Generation.No;
                            Match(Qlx.RECORD);
                            if (Match(Qlx.ROW))
                            {
                                Next();
                                g = Mustbe(Qlx.START, Qlx.END) switch
                                {
                                    Qlx.START => Generation.RowStart,
                                    Qlx.END => Generation.RowEnd,
                                    _ => Generation.No
                                };
                            } else if (Match(Qlx.RECORD))
                            {
                                Next();
                                g = Generation.Serial;
                            }
                            else 
                            {
                                g = Generation.Expression;
                                var gs = lxr.start;
                                var oc = cx.parse;
                                cx.parse = ExecuteStatus.Compile;
                                var nst = cx.db.nextStmt;
                                var tb = cx.db.objects[(long)(m[TableColumn._Table]??-1L)] as Table;
                                for (var b = tb?.rowType.First(); b != null; b = b.Next())
                                    if (b.value() is long p && cx.db.objects[p] is TableColumn co)
                                    {
                                        var nm = co.NameFor(cx) ?? "";
                                        var rv = new QlInstance(LexLp(), cx.GetUid(), cx, nm, -1L, co.defpos);
                                        cx.Add(rv);
                                        cx.Add(nm, LexLp(), rv);
                                    }
                                var gnv = ParseSqlValue(m);
                                var s = new string(lxr.input, gs, lxr.start - gs);
                                cx.Add(gnv);
                                md += (Qlx.VALUE, new TInt(gnv.defpos));
                                md += (Qlx.DEFAULT, new TChar(s));
                                cx.parse = oc;
                            }
                            md += (Qlx.GENERATED, new TInt((int)g));
                            break;
                        }
                    case Qlx.SECURITY:
                        {
                            Next();
                            if (Match(Qlx.LEVEL))
                                Next();
                            md += (Qlx.SECURITY,TLevel.New(MustBeLevel()));
                            if (Match(Qlx.SCOPE))
                            {
                                Next();
                                Grant.Privilege r = Grant.Privilege.NoPrivilege;
                                while (Match(Qlx.READ, Qlx.INSERT, Qlx.UPDATE, Qlx.DELETE))
                                {
                                    switch (tok)
                                    {
                                        case Qlx.READ: r |= Grant.Privilege.Select; break;
                                        case Qlx.INSERT: r |= Grant.Privilege.Insert; break;
                                        case Qlx.UPDATE: r |= Grant.Privilege.Update; break;
                                        case Qlx.DELETE: r |= Grant.Privilege.Delete; break;
                                    }
                                    Next();
                                }
                                md += (Qlx.SCOPE, new TInt((int)r));
                            }
                            break;
                        }
                    case Qlx.LABELS:
                        {
                            Next();
                            var ls = new TSet(Domain.FindOrCreateDomain(cx,new Domain(-1L,Domain.SetType.mem+(Domain.Element,Domain.Char))));
                            var lv = lxr.val as TChar;
                            Mustbe(Qlx.CHARLITERAL);
                            if (lv != null)
                                ls += lv;
                            while (Match(Qlx.AMPERSAND))
                            {
                                Next();
                                lv = lxr.val as TChar;
                                Mustbe(Qlx.CHARLITERAL);
                                if (lv != null)
                                    ls += lv;
                            }
                            md += (Qlx.LABELS, ls);
                            break;
                        }
                    case Qlx.ACTION:
                        {
                            Next();
                            if (Match(Qlx.COLON))
                                Next();
                            var lv = lxr.val;
                            Mustbe(Qlx.INTEGERLITERAL);
                            md += (Qlx.ACTION, lv);
                            break;
                        }
                    default: // e.g. Qlx.RESTRICT, Qlx.CASCADE
                        if (drop)
                            o = new TChar("");
                        md += (tok, o);
                        iv = -1L;
                        Next();
                        break;
                    case Qlx.RPAREN:
                        break;
                }
            }
            if (lp)
                Next();
            if (ds != TNull.Value && !md.Contains(Qlx.DESC))
                md += (Qlx.DESC, ds);
            if (iv != -1L)
                md += (Qlx.INVERTS, new TInt(iv));
            if (iri != TNull.Value)
                md += (Qlx.IRI, iri);
            var ss = new string(lxr.input, st, lxr.start - st);
            return (ss, md);
        }
        internal DBObject ConstraintDefinition(Table tb, TableColumn? tc, bool drop)
        {
            DBObject x;
            Qlx s = Mustbe(Qlx.UNIQUE, Qlx.PRIMARY, Qlx.FOREIGN, Qlx.REFERENCES, Qlx.CHECK, Qlx.CONSTRAINT);
            if (s == Qlx.CHECK && ParseCheckConstraint(tb, tc) is PCheck pc)
                x = cx.Add(pc) ?? throw new DBException("42015");  // returns the checked object
            else
            {
                var key = CTree<int, long>.Empty;
                if (tc != null)
                {
                    key += (0, tc.defpos);
                    tb += (Domain.Representation, tb.representation + (tc.defpos, tc.domain));
                }
                if (Match(Qlx.KEY))
                    Next();
                if (Match(Qlx.LPAREN))
                    key = ParseColsList(tb, Qlx.ROW)?.rowType ?? throw new DBException("42161", "cols");
                else if (tc != null) // && s!=Qlx.REFERENCES
                    key = new CTree<int, long>(0, tc.defpos);
                if (s == Qlx.FOREIGN)
                    Mustbe(Qlx.REFERENCES);
                switch (s)
                {
                    case Qlx.UNIQUE: x = UniqueIndex(tb, key, drop); break;
                    case Qlx.PRIMARY: x = PrimaryIndex(tb, key, drop); break;
                    case Qlx.REFERENCES:
                    case Qlx.FOREIGN: x = Reference(tb, key, drop, s, tc); break;
                    default:
                        throw new PEException("PE50732");
                }
            }
            cx.result = null;
            cx.binding = CTree<long, TypedValue>.Empty;
            return cx.Add(x);
        }
        DBObject UniqueIndex(Table tb, CTree<int,long> key, bool drop)
        {
            var tr = cx.db as Transaction ?? throw new DBException("42105").Add(Qlx.TRANSACTION);
            if (cx.parse == ExecuteStatus.Obey || cx.parse == ExecuteStatus.Compile)
            {
                if (drop)
                {
                    var dx = tb.FindIndex(cx.db, key)?[0] ?? throw new DBException("02000");
                    var ob = cx.Add(new Drop(dx.defpos, cx.db.nextPos, cx.db)) ?? throw new DBException("42105");
                    return dx;
                }
                var px = new PIndex("", tb, key, PIndex.ConstraintType.Unique, tr.nextPos, tr);
                tb = (Table)(cx.Add(px) ?? throw new DBException("42105"));
            }
            return tb;
        }
        DBObject PrimaryIndex(Table tb, CTree<int,long> key, bool drop)
        {
            var name = tb.NameFor(cx);
            var tr = cx.db as Transaction ?? throw new DBException("42105").Add(Qlx.TRANSACTION);
            if (cx.parse == ExecuteStatus.Obey || cx.parse == ExecuteStatus.Compile)
            {
                if (drop)
                {
                    var dx = tb.FindIndex(cx.db, key)?[0] ?? throw new DBException("02000");
                    cx.Add(new Drop(dx.defpos, cx.db.nextPos, cx.db));
                    return dx;
                }
                var px = new PIndex("", tb, key, PIndex.ConstraintType.PrimaryKey, tr.nextPos, tr);
                tb = (Table)(cx.Add(px) ?? throw new DBException("42105"));
            }
            return tb;
        }
        Table Reference(Table tb, CTree<int, long> refs, bool drop, Qlx s, TableColumn? co)
        {
            TConnector? tc = null;
            Domain? rd = null;
            var md = TMetadata.Empty;
            var tr = cx.db as Transaction ?? throw new DBException("42105").Add(Qlx.TRANSACTION);
            var refname = new Ident(this);
            var rt = cx.GetObject(refname.ident) as Table ??
                throw new DBException("42107", refname).Mix();
            var cols = CTree<int, long>.Empty;
            var st = lxr.start;
            var nst = cx.db.nextStmt;
            Mustbe(Qlx.Id);
            if (tok == Qlx.LPAREN)
                cols = ParseColsList(rt)?.rowType ?? throw new DBException("42000").Add(Qlx.REFERENCING);
            else
                cols = refs;
            if (s == Qlx.FOREIGN)
            {
                var km = new TList(Domain.Int, cols);
                md += (Qlx.FOREIGN, km);
            }
            PIndex.ConstraintType ct = (s == Qlx.FOREIGN) ? PIndex.ConstraintType.ForeignKey : PIndex.Reference;
            ct |= PIndex.ConstraintType.RestrictUpdate | PIndex.ConstraintType.RestrictDelete;
            md += (Qlx.REFERENCING, new TTypeSpec(refname.ident, rt));
            // For Alters, we want to see if we already have a referencing column with the right target and keys
            for (var b = tb.rowType.First(); b != null; b = b.Next())
                if (cx._Ob(b.value()) is TableColumn c && c.domain.kind == Qlx.REF)
                    if (s != Qlx.FOREIGN)
                    {
                        if (rt.defpos == c.domain.defpos)
                        {
                            co = c; goto found;
                        }
                    }
                    else if (c.keyMap != CTree<int, long>.Empty)
                    {
                        var kb = c.keyMap.First();
                        for (var kc = cols.First(); kb != null && kc != null; kb = kb.Next(), kc = kc.Next())
                            if (kc.value() != kb.value())
                                continue;
                        co = c; goto found;
                    }
        found:;
            string afn = "";
            if (Match(Qlx.USING))
            {
                Next();
                st = lxr.start;
                if (tok == Qlx.Id)
                {
                    var ic = new Ident(this);
                    Next();
                    var rs = CTree<long, Domain>.Empty;
                    for (var b = refs.First(); b != null; b = b.Next())
                        if (cx._Dom(b.value()) is Domain d)
                            rs += (b.value(), d);
                    var dm = new Domain(cx, rs, refs, (int)rs.Count, BTree<long, ObInfo>.Empty);
                    var pr = cx.GetProcedure(LexDp(), ic.ident, Database.Signature(dm))
                    ?? throw new DBException("42108", ic.ident);
                    afn = "\"" + pr.defpos + "\"";
                }
                else
                {
                    Mustbe(Qlx.LPAREN);
                    ParseSqlValueList(BTree<long, object>.Empty);
                    Mustbe(Qlx.RPAREN);
                    afn = new string(lxr.input, st, lxr.start - st);
                }
            }
            if (Match(Qlx.ON))
            {
                st = lxr.start;
                ct = ParseReferentialAction(ct);
                md += (Qlx.ACTION, new TInt((int)ct));
            }
            Level3.Index? rx = cols == CTree<int, long>.Empty ? rt.FindPrimaryIndex(cx) 
                : rt.FindIndex(cx.db, cols,tb.representation)?[0];
            if (cx.parse == ExecuteStatus.Obey)
            {
                if ((rx == null || (refs.Count != 0 && (int)rx.keys.Length != refs.Count))
                    && cols[0] is long p && cx.obs[p] is TableColumn cr)
                {
                    if (cr.domain.kind == Qlx.Null)// make cr a new simple reference to rt
                    {
                        rd = Table.FindOrCreateRefDomain(cx, rt) ?? throw new DBException("42105");
                        cx.Add(cr + (DBObject._Domain, rd));
                        if (cx.db is Transaction ta && ta.physicals[p] is PColumn pc)
                        {
                            pc.domdefpos = rd.defpos;
                            pc.dataType = rd;
                            ta += (Transaction.Physicals, ta.physicals + (p, pc));
                        }
                    }
                    else if (rx == null)
                        throw new DBException("42111").Mix();
                    else
                        throw new DBException("22207").Mix();
                }
                if (co != null && (co.defpos<Transaction.TransPos||((Transaction)cx.db).physicals.Contains(co.defpos)))
                {
                    if (cx.parse == ExecuteStatus.Obey || cx.parse == ExecuteStatus.Compile)
                        if (drop)
                            cx.Add(new Drop(co.defpos, cx.db.nextPos, cx.db));
                        else
                            cx.Add(new PMetadata("Refs", 0L, co, md.ToString(), md, nst, cx.db.nextPos, cx));
                }
                else
                {
                    var ri = -1L;
                    var ti = tb.infos[cx.role.defpos] ?? new ObInfo(tb.name, Grant.AllPrivileges);
                    var mr = ti.metadata ?? TMetadata.Empty;
                    // if refs.Length==1 and tb[refs[0]].domain is Null, we are constructing a simple reference
                    // and we don't need refindex or keymap or pc
                    // we just need to create the ref domain rd and the connector we want is (cn,TO,rd,refs[0],false,{})
                    if (refs.Count == 1L && refs[0] is long cp
                        && cx.db.objects[cp] is TableColumn c && cx.db.objects[c.tabledefpos] is Table t
                        && (tb.representation[cp] is not Domain cd || cd.kind == Qlx.Null))
                    {
                        tc = TConnector.New(cx,t,Qlx.TO, cx.NameFor(cp) ?? "", rt, cp, false, md.ToString(), md);
                        if (cx.db.objects[cp] is TableColumn ac)
                        {
                            ac = (TableColumn)cx.Add(ac + (QuerySearch.Action, ct));
                            cx.db += ac;
                        }
                        if (tr.physicals[cp] is PColumn pc)
                            pc.flags += (int)ct;
                        else if (rd is not null)
                        {
                            mr += (Qlx.REF, new TTypeSpec("", rd));
                            mr += (Qlx.ACTION, new TInt((int)ct));
                        }
                    }
                    else if (refs != CTree<int, long>.Empty) // have we a keyMap?
                    {
                        // There will be no Index constructed, but we need to pick up refs on Database.Load
                        var km = new PIndex(rt.NameFor(cx), rt, refs, PIndex.ConstraintType.ForeignKey, cx.db.nextPos, cx.db);
                        cx.Add(km);
                        ri = km.ppos;
                        if (cx.parse == ExecuteStatus.Obey || cx.parse == ExecuteStatus.Compile)
                        {
                            var dm = Table.FindOrCreateRefDomain(cx, rt);
                            if (co?.domain.kind == Qlx.SET)
                                dm = Domain.FindOrCreateDomain(cx, new Domain(-1L, Qlx.SET, dm));
                            var pc = new PColumn3(tb, refname.ident, dm, "", md, cx.db.nextStmt, cx.db.nextPos, cx)
                            {
                                refindex = ri,
                                keymap = refs
                            };
                            pc.flags = PIndex.ReferentialAction(pc.flags, ct);
                            tb = (Table)(cx.Add(pc) ?? throw new DBException("42105"));
                            tc = new TConnector(Qlx.TO, "", rt, pc.defpos, true);
                            // in this case, we note the extra column in table metadata so that it will get placed
                            // after the table display at the end of CreateTable parsing
                            var hs = mr[Qlx.TRIM] as TSet ?? new TSet(Domain.IntSet);
                            mr += (Qlx.TRIM, hs + new TInt(pc.defpos));
                        }
                    }
                    if (tc != null)
                    {
                        var ts = mr[Qlx.REFERENCES] as TSet ?? new TSet(Domain.ConnectorSet);
                        mr += (Qlx.REFERENCES, ts + tc);
                        ti += (ObInfo._Metadata, mr);
                        tb += (DBObject.Infos, tb.infos + (cx.role.defpos, ti));
                        tb = tb.Add(cx,tc);
                        cx.Add(tb);
                        cx.db += tb;
                    }
                }
            }
            return tb;
        }
        PIndex.ConstraintType ParseReferentialAction(PIndex.ConstraintType ct, bool drop=false)
        {
            while (Match(Qlx.ON))
            {
                Next();
                Qlx when = Mustbe(Qlx.UPDATE, Qlx.DELETE);
                Qlx what = Mustbe(Qlx.RESTRICT, Qlx.CASCADE, Qlx.SET, Qlx.NO);
                if (what == Qlx.SET)
                    what = Mustbe(Qlx.DEFAULT, Qlx.NULL);
                else if (what == Qlx.NO)
                {
                    Mustbe(Qlx.ACTION);
                    throw new DBException("42123").Mix();
                }
                PIndex.ConstraintType f;
                if (when == Qlx.UPDATE)
                {
                    f = what switch
                    {
                        Qlx.CASCADE => PIndex.ConstraintType.CascadeUpdate,
                        Qlx.DEFAULT => PIndex.ConstraintType.SetDefaultUpdate,
                        Qlx.NULL => PIndex.ConstraintType.SetNullUpdate,
                        Qlx.RESTRICT => PIndex.ConstraintType.RestrictUpdate,
                        _ => PIndex.ConstraintType.NoType
                    };
                    ct = drop? (ct&~f)|PIndex.Updates : (ct&~PIndex.Updates)|f;
                }
                else
                {
                    f = what switch
                    {
                        Qlx.CASCADE => PIndex.ConstraintType.CascadeDelete,
                        Qlx.DEFAULT => PIndex.ConstraintType.SetDefaultDelete,
                        Qlx.NULL => PIndex.ConstraintType.SetNullDelete,
                        Qlx.RESTRICT => PIndex.ConstraintType.RestrictDelete,
                        _ => PIndex.ConstraintType.NoType
                    };
                    ct = drop? (ct&~f)|PIndex.Deletes : (ct&~PIndex.Deletes)|f;
                }
            }
            return ct;
        }

        // Connector= [id'=']Type_id{'|'Type_id}[SET][Domain_id] Metadata
        // Default connector names have form FROMk/TOk/WITHk
        (Table, TSet) ParseConnector(Table et, TSet cl, Qlx tk, int k)
        {
            var xl = CTree<Domain,bool>.Empty;
            var nst = cx.db.nextStmt;
            var sc = "";
            var ln = lxr.val;
            Mustbe(Qlx.Id);
            if (tok == Qlx.EQL)
            {
                sc = ln.ToString();
                Next();
                ln = lxr.val;
            }
            if (cx.FindTable(ln.ToString()) is Table tp)
                xl += ((Domain)cx.Add(tp),true);
            if (sc != "")
                Mustbe(Qlx.Id);
            if (sc == "")
                sc = tk.ToString()+k;
            Match(Qlx.TO,Qlx.WITH);
            while (tok == Qlx.VBAR)
            {
                Next();
                ln = lxr.val;
                tp = (Table)(cx._Ob(cx.role.nodeTypes[ln.ToString()]) ?? throw new DBException("42107", ln));
                xl += ((Domain)cx.Add(tp),true);
                Mustbe(Qlx.Id);
            }
            var s = false;
            if (Match(Qlx.SET))
            {
                s = true;
                Next();
            }
            var ct = xl.First()?.key();
            if (xl.Count > 1)
            {
                var sb = new StringBuilder();
                var cm = "";
                for (var b = xl.First(); b != null; b = b.Next())
                {
                    sb.Append(cm); cm = "|";
                    sb.Append(b.key().NameFor(cx));
                }
                var tn = sb.ToString();
                var xp = cx.db.nextPos;
                if (cx.db.role.dbobjects[tn] is long yp && yp!=0L)
                {
                    xp = yp;
                    ct = (Domain)(cx._Ob(xp) ?? Domain.Content);
                }
                else
                {
                    var tu = new Table(-1L, Qlx.UNION, xl, cx.role.defpos)
                        + (DBObject.Infos, new BTree<long, ObInfo>(cx.role.defpos, new ObInfo(tn)));
                    var up = cx.db.types[tu];
                    if (up != 0L)
                        ct = (Domain)(cx._Ob(up) ?? throw new PEException("PE60664"));
                    else
                    {
                        var pt = new PCompound(xl, xp, cx);
                        cx.Add(pt);
                        tu = pt.domain ?? tu;
                        ct = (Domain?)cx.Add(tu) ?? throw new PEException("PE60665");
                        cx.db += ct;
                    }
                }
            }
            var dm = ParseStandardDataType();
            if (dm.kind == Qlx.Null)
                dm = ct;
            if (ct is null || dm is null)
                throw new DBException("42000");
            var cd = s ? new Domain(-1L, Qlx.SET, dm) : dm;
            string ts = "";
            var tm = TMetadata.Empty;
            if (cx.parsingGQL!=Context.ParsingGQL.Match && StartMetadata(Qlx.CONNECTING))
                (ts, tm) = ParseMetadata(Qlx.CONNECTING,BTree<long,object>.Empty);
            var cp = et.names[sc].Item2;
            TConnector? cc = null;
            if (cp > 0)
            {
                cc = new TConnector(tk, sc, cd, cp, false, ts, tm);
                et = et.Add(cx, cc);
            }
            else
            {
                var np = cx.db.nextPos;
                var rd = (cx.db.refTypes[ct.defpos] is long rp && rp != 0L) ? cx._Ob(rp) as Domain
                    : (Domain?)cx.Add(new PDomain(Physical.Type.PDomain, "", Qlx.REF, 0, 0, CharSet.UCS,
                    ct.culture.Name, "", ct, cx.db.nextPos, cx));
                if (rd is null) throw new PEException("PE33611");
                if (rd.defpos == np)
                    cx.Install(rd);
                var pc = new PColumn3(et, sc, rd, "", tm + (Qlx.REFERENCING, new TInt(cd.defpos)), nst, cx.db.nextPos, cx);
                cc = new TConnector(tk, sc, cd, pc.defpos, false, ts, tm);
                et = et.Add(cx, cc);
                pc.FromTCon(cc);
                et = (Table)(cx.Add(pc) ?? throw new DBException("42105"));
                et += (DBObject._Framing, et.framing + new Framing(cx, nst));
                cx.Add(et);
                var tc = (TableColumn)(cx.db.objects[pc.defpos]??throw new PEException("PE67812"));
                var ci = tc.infos[cx.role.defpos] ?? new ObInfo(tc.NameFor(cx));
                ci += (ObInfo._Metadata, ci.metadata + tm);
                cx.Add(tc + (DBObject.Infos,et.infos+(cx.role.defpos,ci)));
                cx.db += tc;
                cx.db += et;
                /*        var nc = cx.obs[pc.defpos] as TableColumn ?? throw new DBException("42105");
                        nc += (TableColumn.Connectors, nc.cs + (cd,cc)); 
                        if (tm != null)
                            nc += (ObInfo._Metadata, tm); */
                if (tm?.Contains(Qlx.MINVALUE) == true || tm?.Contains(Qlx.MAXVALUE) == true)
                    cx.MetaPend(et.defpos, pc.defpos, cc.cs, cc.cm ?? TMetadata.Empty);
                //    var di = new Domain(-1L, cx, Qlx.ROW, new BList<DBObject>(nc), 1);
                //    var px = new PIndex(sc, et, di, 0, -1L, cx.db.nextPos, cx.db, false);
                //    cx.Add(px);
                //    cx.db += (cx.obs[px.ppos] as Level3.Index) ?? throw new DBException("42105");
                /*      cx.Add(nc);
                      cx.db += nc; */
                //    cx.Add(px); // returns index
                et = (Table)(cx._Ob(et.defpos) ?? throw new DBException("42105").Add(Qlx.REF));
            }
            cx.db += et;
            var ns = new TSet(Domain.ConnectorSet);
            for (var b=cl.First();b!=null;b=b.Next()) // remove any connector for this column
            {
                var e = b.Value() as TConnector ?? throw new PEException("PE73671");
                if (e.cp!=cc.cp)
                    ns += e;
            }
            return (et, ns + cc);
        }
         /// <summary>
        /// Called from ALTER and CREATE parsers. This is the first time we see the proc-clause,
        /// and we must parse it to add any physicals needed to declare Domains and Types 
        /// before we add the PProcedure/Alter physical.
        /// CREATE (PROCEDURE|FUNCTION) id '(' Parameters ')' [RETURNS Type] Body
        /// ALTER (PROCEDURE|FUNCTION) id '(' Parameters ')' [RETURNS Type] AlterBody
        /// </summary>
        /// <param name="func">whether it is a function</param>
        /// <param name="create">whether it is CREATE</param>
        /// <returns>the new Executable</returns>
        public void ParseProcedureClause(bool func, Qlx create)
        {
            var op = cx.parse;
            var nst = cx.db.nextStmt;
            var m = BTree<long, object>.Empty;
            var n = new Ident(lxr.val.ToString(),cx.db.nextPos); // n.uid will match pp.ppos
            var pi = new ObInfo(n.ident,
                Grant.Privilege.Owner | Grant.Privilege.Execute | Grant.Privilege.GrantExecute);
            cx.parse = ExecuteStatus.Compile;
            Mustbe(Qlx.Id);
            int st = lxr.start;
            var ps = ParseParameters(n);
            var a = Database.Signature(ps);
            var ap = LexLp();
            var rdt = func ? ParseReturnsClause(n) : Domain.Null;
            if (Match(Qlx.EOF) && create == Qlx.CREATE)
                throw new DBException("42000", "EOF").Mix();
            var pr = cx.GetProcedure(LexDp(), n.ident, a);
            PProcedure? pp = null;
            if (pr == null)
            {
                if (create == Qlx.CREATE)
                {
                    // create a preliminary version of the PProcedure without parsing the body
                    // in case the procedure is recursive (the body is parsed below)
                    pp = new PProcedure(n.ident, ps,
                        rdt, pr, new Ident(lxr.input.ToString() ?? "", n.uid), nst, cx.db.nextPos, cx);
                    pr = new Procedure(pp.defpos, cx, ps, Domain.Null,
                        new BTree<long, object>(DBObject.Definer, cx.role.defpos)
                        + (DBObject._Domain,rdt)
                        + (DBObject.Infos, new BTree<long, ObInfo>(cx.role.defpos, pi)));
                    pr = (Procedure)(cx.Add(pp) ?? pr);
                    pp.dataType = pr.domain;
                    cx.db += pr;
                }
                else
                    throw new DBException("42108", n.ToString()).Mix();
            }
            else
                if (create == Qlx.CREATE)
                throw new DBException("42167", n.ident, ps.Length).Mix();
            if (Match(Qlx.EOF) && create == Qlx.CREATE)
                throw new DBException("42000", "EOF").Mix();
            var oa = cx.anames;
            var od = cx.defs;
            cx.anames += (n.ident, (ap,pr.defpos));
            cx.defs += (pr.defpos, ps.names);
            if (create == Qlx.ALTER && tok == Qlx.TO)
            {
                Next();
                Mustbe(Qlx.Id);
                cx.db += pr;
            }
            else if (create == Qlx.ALTER && (StartMetadata(Qlx.FUNCTION) || Match(Qlx.ALTER, Qlx.ADD, Qlx.DROP)))
                ParseAlterBody(pr);
            else
            {
                var lp = LexDp();
                if (StartMetadata(Qlx.FUNCTION))
                {
                    var (ss, tm) = ParseMetadata(Qlx.FUNCTION,m);
                    var pm = new PMetadata3(n.ident, 0, pr, ss,  tm, nst, cx.db.nextPos, cx);
                    cx.Add(pm);
                }
                var s = new Ident(new string(lxr.input, st, lxr.start - st), lp);
                if (tok != Qlx.EOF && tok != Qlx.SEMICOLON)
                {
                    cx.AddParams(pr);
                    cx.Add(pr);
                    var bd = ParseStatements(m+(Procedure.ProcBody,true)
                        +(DBObject.Scope,ap)+(DBObject._Domain,pr.domain)
                        + (NestedStatement.WfOK,true)) ?? throw new DBException("42000", "Statement");
                    cx.Add(pr);
                    var ns = cx.db.nextStmt;
                    var fm = new Framing(cx, pp?.nst ?? ns);
                    s = new Ident(new string(lxr.input, st, lxr.start - st), lp);
                    if (pp != null)
                    {
                        pp.source = s;
                        pp.proc = bd?.defpos ?? throw new DBException("42000", "Body missing");
                        pp.framing = fm;
                    }
                    pr += (DBObject._Framing, fm);
                    pr += (Procedure.Clause, s.ident);
                    pr += (Procedure.Body, bd.defpos);
                    if (pp is not null)
                        cx.Add(pp);
                    cx.Add(pr);
                    cx.result = null;
                    cx.binding = CTree<long, TypedValue>.Empty;
                    cx.parse = op;
                }
                if (create == Qlx.CREATE)
                    cx.db += pr;
                var cix = pr.defpos;
                if (pp == null)
                {
                    var pm = new Modify(pr.defpos, pr, s, nst, cx.db.nextPos, cx);
                    cx.Add(pm); // finally add the Modify
                }
            }
            cx.anames = oa;
            cx.defs = od;
            cx.result = null;
            cx.binding = CTree<long, TypedValue>.Empty;
            cx.parse = op;
        }
        internal (Domain, Domain) ParseProcedureHeading(Ident pn)
        {
            var ps = Domain.Null;
            var oi = Domain.Null;
            if (tok != Qlx.LPAREN)
                return (ps, Domain.Null);
            ps = ParseParameters(pn);
            LexDp(); // for synchronising with CREATE
            if (Match(Qlx.RETURNS))
            {
                Next();
                oi = ParseDataType(pn);
            }
            return (ps, oi);
        }
        /// <summary>
        /// Function metadata is used to control display of output from tble-valued functions
        /// </summary>
        /// <param name="pr"></param>
        void ParseAlterBody(Procedure pr)
        {
            if (pr.domain.kind != Qlx.Null)
                return;
            if (pr.domain.Length == 0)
                return;
            ParseAlterOp(pr.domain);
            while (tok == Qlx.COMMA)
            {
                Next();
                ParseAlterOp(pr.domain);
            }
        }
        /// <summary>
        /// Parse a parameter tree
        /// </summary>
        /// <param name="pn">The proc/method name</param>
        /// <param name="xp">The UDT if we are in CREATE TYPE (null if in CREATE/ALTER METHOD or if no udt)</param>
        /// <returns>the tree of formal procparameters</returns>
		internal Domain ParseParameters(Ident pn, Domain? xp = null)
        {
            var op = cx.parse;
            cx.parse = ExecuteStatus.Compile;
            Mustbe(Qlx.LPAREN);
            var r = BList<DBObject>.Empty;
            while (tok != Qlx.RPAREN)
            {
                var pp = ParseProcParameter(pn, xp);
                r += pp;
                if (pp.name is not null)
                    cx.names += (pp.name, (LexLp(),pp.defpos));
                if (tok != Qlx.COMMA)
                    break;
                Next();
            }
            Mustbe(Qlx.RPAREN);
            cx.parse = op;
            return (r.Length>0)?new Domain(Qlx.ROW, cx, r):Domain.Null;
        }
        internal Domain ParseReturnsClause(Ident pn)
        {
            var on = cx.names;
            if (!Match(Qlx.RETURNS))
                return Domain.Null;
            Next();
            Match(Qlx.TABLE); // backward compatibility: GQL doesn't know TABLE
            StartDataType();
            if (tok == Qlx.Id)
            {
                var s = lxr.val.ToString();
                Next();
                var ob = (Domain)(cx._Ob(cx.role.dbobjects[s])
                    ?? throw new DBException("42119", s));
                return ob;
            }
            var dm = ParseDataType(pn);
            cx.Add(dm);
            cx.names = on;
            return dm;
        }
        /// <summary>
        /// parse a formal parameter
        /// </summary>
        /// <param name="pn">The procedure or method</param>
        /// <param name="xp">The UDT if in CREATE TYPE</param>
        /// <returns>the procparameter</returns>
		FormalParameter ParseProcParameter(Ident pn, Domain? xp = null)
        {
            Qlx pmode = Qlx.IN;
            if (Match(Qlx.IN, Qlx.OUT, Qlx.INOUT))
            {
                pmode = tok;
                Next();
            }
            var n = new Ident(this);
            Mustbe(Qlx.Id);
            var p = new FormalParameter(n.uid, pmode, n.ident, ParseDataType(n))
                + (DBObject._From, pn.uid);

            cx.Add(p);
    //        if (xp == null) // prepare to parse a body
     //           cx.names += (pn.ident, pn.uid);
            if (Match(Qlx.RESULT))
            {
                p += (FormalParameter.Result, true);
                cx.Add(p);
                Next();
            }
            return p;
        }
        /// <summary>
		/// Declaration = 	DECLARE id { ',' id } Type
		/// |	DECLARE id CURSOR FOR QueryExpression [ FOR UPDATE [ OF Cols ]] 
        /// |   HandlerDeclaration .
        /// </summary>
        /// <returns>the Executable valueType of the parse</returns>
		Executable ParseDeclaration()
        {
            var lp = LexDp();
            var ap = LexLp();
            Next();
            if (Match(Qlx.CONTINUE, Qlx.EXIT, Qlx.UNDO))
                return (Executable)cx.Add(ParseHandlerDeclaration());
            var n = new Ident(this);
            Mustbe(Qlx.Id);
            LocalVariableDec lv;
            if (Match(Qlx.CURSOR))
            {
                Next();
                Mustbe(Qlx.FOR);
                var cs = ParseSelectStatement(BTree<long,object>.Empty);
                var cu = (RowSet?)cx.obs[cs.result] ?? throw new PEException("PE1557");
                var sc = new SqlCursor(n.uid, cu, n.ident);
                cx.result = null;
                cx.Add(sc);
                lv = new CursorDeclaration(lp, sc, cu);
                cx.Add(n.ident, ap, sc);
            }
            else
            {
                var ld = ParseDataType();
                var vb = new QlValue(n, BList<Ident>.Empty, cx, ld);
                cx.Add(vb);
                lv = new LocalVariableDec(lp, vb);
                if (Match(Qlx.EQL, Qlx.DEFAULT))
                {
                    Next();
                    var iv = ParseSqlValue(new BTree<long,object>(DBObject._Domain,ld));
                    cx.Add(iv);
                    lv += (LocalVariableDec.Init, iv.defpos);
                }
                cx.Add(n.ident,ap, vb);
            }
            cx.Add(lv);
            return lv;
        }
        /// <summary>
        /// |	DECLARE HandlerType HANDLER FOR ConditionList Statement .
        /// HandlerType = 	CONTINUE | EXIT | UNDO .
        /// </summary>
        /// <returns>the Executable resulting from the parse</returns>
        HandlerStatement ParseHandlerDeclaration()
        {
            var hs = new HandlerStatement(LexDp(), tok, new Ident(this).ident);
            Mustbe(Qlx.CONTINUE, Qlx.EXIT, Qlx.UNDO);
            Mustbe(Qlx.HANDLER);
            Mustbe(Qlx.FOR);
            hs += (HandlerStatement.Conds, ParseConditionValueList());
            ParseStatement(new BTree<long,object>(NestedStatement.WfOK,true));
            if (cx.exec is not Executable a) throw new DBException("42161", "handler");
            cx.Add(a);
            hs = hs + (HandlerStatement.Action, a.defpos) + (DBObject.Dependents, a.dependents);
            cx.Add(hs);
            return hs;
        }
        /// <summary>
		/// ConditionList =	Condition { ',' Condition } .
        /// </summary>
        /// <returns>the tree of conditions</returns>
        BList<string> ParseConditionValueList()
        {
            var r = new BList<string>(ParseConditionValue());
            while (tok == Qlx.COMMA)
            {
                Next();
                r += ParseConditionValue();
            }
            return r;
        }
        /// <summary>
		/// Condition =	Condition_id | SQLSTATE string | SQLEXCEPTION | SQLWARNING | (NOT FOUND) .
        /// </summary>
        /// <returns>a string</returns>
        string ParseConditionValue()
        {
            var n = lxr.val;
            if (Match(Qlx.SQLSTATE))
            {
                Next();
                if (Match(Qlx.VALUE))
                    Next();
                n = lxr.val;
                Mustbe(Qlx.CHARLITERAL);
                switch (n.ToString()[..2])
                { // handlers are not allowed to defeat the transaction machinery
                    case "25": throw new DBException("2F003").Mix();
                    case "40": throw new DBException("2F003").Mix();
                    case "2D": throw new DBException("2F003").Mix();
                }
            }
            else if (Match(Qlx.SQLEXCEPTION, Qlx.SQLWARNING, Qlx.NOT))
            {
                if (tok == Qlx.NOT)
                {
                    Next();
                    Mustbe(Qlx.FOUND);
                    n = new TChar("NOT_FOUND");
                }
                else
                {
                    n = new TChar(tok.ToString());
                    Next();
                }
            }
            else
                Mustbe(Qlx.Id);
            return n.ToString();
        }
		NestedStatement ParseNestedStatement(BTree<long,object> m)
        {
            var cs = new NestedStatement(LexDp(), cx, CList<long>.Empty, m);
            var st = Mustbe(Qlx.BEGIN,Qlx.LBRACE);
            var et = (st == Qlx.BEGIN) ? Qlx.END : Qlx.RBRACE;
            var lp = LexDp();
            if (Match(Qlx.TRANSACTION))
                throw new DBException("22G01", "Nested transactions are not supported").ISO();
            var rr = CList<long>.Empty;
            var oa = cx.anames;
            cx.anames = cx.names;
            while (tok != et && StartStatement() && ParseStatement(m) is Executable a)
            {
                rr += cx.Add(a).defpos;
                BindingAggs(rr);
                if (Match(Qlx.SEMICOLON, Qlx.NEXT))
                {
                    // unbind any local GqlNode names
                    for (var b = cx.names.First(); b != null; b = b.Next())
                    {
                        if (b.value().Item2 is long bp && cx.obs[bp] is GqlNode n
                            && n.name?[0] != '#' && !cx.anames.Contains(b.key()))
                        {
                            if (n is GqlReference nr)
                                bp = nr.refersTo;
                            if (bp>lp)
                                cx.names -= b.key();
                        }
                    }
                    Next();
                }
            }
            Mustbe(et);
            cx.anames = oa;
            cs += (cx, NestedStatement.Stms, rr);
            cx.Add(cs);
            return cs;
        }
        /// <summary>
        /// GetDiagnostics = GET DIAGMOSTICS Target = ItemName { , Target = ItemName }
        /// </summary>
        GetDiagnostics ParseGetDiagnosticsStatement()
        {
            Next();
            Mustbe(Qlx.DIAGNOSTICS);
            var r = new GetDiagnostics(LexDp());
            for (; ; )
            {
                var t = ParseSqlValueEntry(BTree<long,object>.Empty);
                cx.Add(t);
                Mustbe(Qlx.EQL);
                Match(Qlx.NUMBER, Qlx.MORE, Qlx.COMMAND_FUNCTION, Qlx.COMMAND_FUNCTION_CODE,
                    Qlx.DYNAMIC_FUNCTION, Qlx.DYNAMIC_FUNCTION_CODE, Qlx.ROW_COUNT,
                    Qlx.TRANSACTIONS_COMMITTED, Qlx.TRANSACTIONS_ROLLED_BACK,
                    Qlx.TRANSACTION_ACTIVE, Qlx.CATALOG_NAME,
                    Qlx.CLASS_ORIGIN, Qlx.COLUMN_NAME, Qlx.CONDITION_NUMBER,
                    Qlx.CONNECTION_NAME, Qlx.CONSTRAINT_CATALOG, Qlx.CONSTRAINT_NAME,
                    Qlx.CONSTRAINT_SCHEMA, Qlx.CURSOR_NAME, Qlx.MESSAGE_LENGTH,
                    Qlx.MESSAGE_OCTET_LENGTH, Qlx.MESSAGE_TEXT, Qlx.PARAMETER_MODE,
                    Qlx.PARAMETER_NAME, Qlx.PARAMETER_ORDINAL_POSITION,
                    Qlx.RETURNED_SQLSTATE, Qlx.ROUTINE_CATALOG, Qlx.ROUTINE_NAME,
                    Qlx.ROUTINE_SCHEMA, Qlx.SCHEMA_NAME, Qlx.SERVER_NAME, Qlx.SPECIFIC_NAME,
                    Qlx.SUBCLASS_ORIGIN, Qlx.TABLE_NAME, Qlx.TRIGGER_CATALOG,
                    Qlx.TRIGGER_NAME, Qlx.TRIGGER_SCHEMA,
                    Qlx.SESSION_SET_SCHEMA_COMMAND, Qlx.SESSION_SET_TIME_ZONE_COMMAND,
                    Qlx.SESSION_SET_PROPERTY_GRAPH_PARAMETER_COMMAND,
                    Qlx.SESSION_SET_BINDING_TABLE_PARAMETER_COMMAND,
                    Qlx.SESSION_SET_VALUE_PARAMETER_COMMAND, Qlx.SESSION_RESET_COMMAND,
                    Qlx.SESSION_CLOSE_COMMAND, Qlx.START_TRANSACTION_COMMAND,
                    Qlx.ROLLBACK_COMMAND, Qlx.COMMIT_COMMAND, Qlx.CREATE_SCHEMA_STATEMENT,
                    Qlx.DROP_SCHEMA_STATEMENT, Qlx.CREATE_GRAPH_STATEMENT,
                    Qlx.DROP_GRAPH_STATEMENT,Qlx.CREATE_GRAPH_TYPE_STATEMENT,
                    Qlx.DROP_GRAPH_TYPE_STATEMENT,Qlx.INSERT_STATEMENT,
                    Qlx.SET_STATEMENT,Qlx.REMOVE_STATEMENT,Qlx.DELETE_STATEMENT,
                    Qlx.MATCH_STATEMENT, Qlx.FILTER_STATEMENT, Qlx.LET_STATEMENT,
                    Qlx.FOR_STATEMENT,Qlx.ORDER_BY_AND_PAGE_STATEMENT,
                    Qlx.RETURN_STATEMENT,Qlx.SELECT_STATEMENT,
                    Qlx.CALL_PROCEDURE_STATEMENT);
                r += (cx, GetDiagnostics.List, r.list + (t.defpos, tok));
                Mustbe(Qlx.NUMBER, Qlx.MORE, Qlx.COMMAND_FUNCTION, Qlx.COMMAND_FUNCTION_CODE,
                    Qlx.DYNAMIC_FUNCTION, Qlx.DYNAMIC_FUNCTION_CODE, Qlx.ROW_COUNT,
                    Qlx.TRANSACTIONS_COMMITTED, Qlx.TRANSACTIONS_ROLLED_BACK,
                    Qlx.TRANSACTION_ACTIVE, Qlx.CATALOG_NAME,
                    Qlx.CLASS_ORIGIN, Qlx.COLUMN_NAME, Qlx.CONDITION_NUMBER,
                    Qlx.CONNECTION_NAME, Qlx.CONSTRAINT_CATALOG, Qlx.CONSTRAINT_NAME,
                    Qlx.CONSTRAINT_SCHEMA, Qlx.CURSOR_NAME, Qlx.MESSAGE_LENGTH,
                    Qlx.MESSAGE_OCTET_LENGTH, Qlx.MESSAGE_TEXT, Qlx.PARAMETER_MODE,
                    Qlx.PARAMETER_NAME, Qlx.PARAMETER_ORDINAL_POSITION,
                    Qlx.RETURNED_SQLSTATE, Qlx.ROUTINE_CATALOG, Qlx.ROUTINE_NAME,
                    Qlx.ROUTINE_SCHEMA, Qlx.SCHEMA_NAME, Qlx.SERVER_NAME, Qlx.SPECIFIC_NAME,
                    Qlx.SUBCLASS_ORIGIN, Qlx.TABLE_NAME, Qlx.TRIGGER_CATALOG,
                    Qlx.TRIGGER_NAME, Qlx.TRIGGER_SCHEMA,
                    Qlx.SESSION_SET_SCHEMA_COMMAND, Qlx.SESSION_SET_TIME_ZONE_COMMAND,
                    Qlx.SESSION_SET_PROPERTY_GRAPH_PARAMETER_COMMAND,
                    Qlx.SESSION_SET_BINDING_TABLE_PARAMETER_COMMAND,
                    Qlx.SESSION_SET_VALUE_PARAMETER_COMMAND, Qlx.SESSION_RESET_COMMAND,
                    Qlx.SESSION_CLOSE_COMMAND, Qlx.START_TRANSACTION_COMMAND,
                    Qlx.ROLLBACK_COMMAND, Qlx.COMMIT_COMMAND, Qlx.CREATE_SCHEMA_STATEMENT,
                    Qlx.DROP_SCHEMA_STATEMENT, Qlx.CREATE_GRAPH_STATEMENT,
                    Qlx.DROP_GRAPH_STATEMENT, Qlx.CREATE_GRAPH_TYPE_STATEMENT,
                    Qlx.DROP_GRAPH_TYPE_STATEMENT, Qlx.INSERT_STATEMENT,
                    Qlx.SET_STATEMENT, Qlx.REMOVE_STATEMENT, Qlx.DELETE_STATEMENT,
                    Qlx.MATCH_STATEMENT, Qlx.FILTER_STATEMENT, Qlx.LET_STATEMENT,
                    Qlx.FOR_STATEMENT, Qlx.ORDER_BY_AND_PAGE_STATEMENT,
                    Qlx.RETURN_STATEMENT, Qlx.SELECT_STATEMENT,
                    Qlx.CALL_PROCEDURE_STATEMENT);
                if (tok != Qlx.COMMA)
                    break;
                Next();
            }
            return (GetDiagnostics)cx.Add(r);
        }
        /// <summary>
        /// Label =	[ label ':' ] .
        /// Some procedure statements have optional labels. We deal with these here
        /// </summary>
        /// <param name="xp">the expected ob type if any</param>
		Executable ParseLabelledStatement(BTree<long, object> m)
        {
            var (sc,il) = ParseIdentChain(false);
            var lp = lxr.start;
            var cp = LexDp();
            // OOPS: according to SQL 2003 there MUST follow a colon for a labelled statement
            if (tok == Qlx.COLON)
            {
                Next();
                var s = sc.ident;
                var e = tok switch
                {
                    Qlx.BEGIN => ParseNestedStatement(m+(Executable.Label,s)),
                    Qlx.FOR => ParseForStatement(m+(Executable.Label, s)),
                    Qlx.LOOP => ParseLoopStatement(m+(Executable.Label, s)),
                    Qlx.REPEAT => ParseRepeat(m+(Executable.Label, s)),
                    Qlx.WHILE => ParseSqlWhile(m+(Executable.Label, s)),
                    _ => throw new DBException("26000", s).ISO(),
                };
                return (Executable)cx.Add(e);
            }
            // OOPS: but we'q better allow a procedure call here for backwards compatibility
            else if (tok == Qlx.LPAREN)
            {
                Next();
                cp = LexDp();
                var ps = ParseSqlValueList(m);
                Mustbe(Qlx.RPAREN);
                var a = cx.db.Signature(cx,ps);
                var pr = cx.GetProcedure(cp, sc.ident, a) ??
                    throw new DBException("42108", sc.ident);
                var c = new SqlProcedureCall(cp, cx, pr, ps);
                return (Executable)cx.Add(new CallStatement(cx.GetUid(), c));
            }
            // OOPS: and a simple assignment for backwards compatibility
            else if (Identify(sc, il, Domain.Content) is DBObject vb)
            {
                if (vb is GqlNode gn)
                {
                    return (Executable)cx.Add(ParseTriple(gn));
                }
                if (vb is QlInstance vc && cx._Ob(vc.sPos) is TableColumn tc)
                    vb = tc;
                Mustbe(Qlx.EQL);
                var va = ParseSqlValue(m+(DBObject._Domain, vb.domain));
                var sa = new AssignmentStatement(cp, vb, va);
                return (Executable)cx.Add(sa);
            }
            return Executable.Empty;
        }
        Executable ParseTriple(GqlNode gn)
        {
            var lp = LexLp();
            var (pi,pl) = ParseIdentChain();
            if (Match(Qlx.Id))
            {
                var va = ParseSqlValue(BTree<long, object>.Empty);
                if ((cx.db.objects[cx.role.edgeTypes[pi.ident]] as Table
                    ?? cx.db.objects[cx.role.nodeTypes[pi.ident]] as Table) is Table et)
                {
                    var gi = ObTree.Empty;
                    gi += (lp-1,gn);
                    var i = new Ident(this);
                    gi += (lp,new GqlNode(cx,i,new BList<Ident>(i), 
                        CTree<string, QlValue>.Empty, CTree<long,TGParam>.Empty,et,
                        BTree<long,object>.Empty+(GqlNode.Before, new CTree<GqlNode, Qlx>(gn, Qlx.ARROWR)) 
                        +(GqlNode.After, new CTree<GqlNode, bool>((GqlNode)va, true))));
                    gi += (lp+1, va);
                    return (Executable)cx.Add(new GraphInsertStatement(lp, false,
                        new BList<ObTree>(gi), Executable.Empty));
                }
                else
                {
                    var ps = FindProps(pi.ident, BTree<long, TableColumn>.Empty, gn.domain, va.domain);
                    if (ps.Count > 1)
                        throw new DBException("42003");
                    if (ps.First()?.value() is TableColumn c)
                        return (Executable)cx.Add(new AssignmentStatement(cx.GetUid(),
                            new SqlField(pi, cx, c.seq, gn.defpos, c.domain, c.defpos), va));
                    if (Identify(pi, pl, Domain.Content) is DBObject po && po is GqlEdge ge)
                    {
                        var (oi, ol) = ParseIdentChain();
                        if (Match(Qlx.Id) && Identify(oi, ol, Domain.Content) is GqlNode go)
                        {
                            var tl = ObTree.Empty;
                            tl += (gn.defpos, gn);
                            tl += (ge.defpos, ge);
                            tl += (go.defpos, go);
                            if (Match(Qlx.COMMA))
                                Next();
                            return (Executable)cx.Add(new GraphInsertStatement(lp, false, new BList<ObTree>(tl), Executable.Empty));
                        }
                    }
                }
            }
            throw new DBException("42000");
        }

        private BTree<long,TableColumn> FindProps(string ident, BTree<long,TableColumn> ps, params Domain[] domains)
        {
            foreach (var d in domains)
                ps += d.FindProps(cx,ident);
            return ps;
        }

        /// <summary>
        /// Assignment = 	SET Target '='  TypedValue { ',' Target '='  TypedValue }
        /// 	|	SET '(' Target { ',' Target } ')' '='  TypedValue .
        ///  SET Target TO 
        /// </summary>
        Executable ParseAssignment()
        {
            var lp = LexDp();
            var m = BTree<long, object>.Empty;
            Next();
            if (tok == Qlx.LPAREN)
                return ParseMultipleAssignment();
            if (Match(Qlx.AUTHORIZATION, Qlx.ROLE, Qlx.TIMEOUT, Qlx.TABLE, Qlx.DOMAIN, Qlx.TYPE,
                Qlx.PROCEDURE, Qlx.FUNCTION, Qlx.TRIGGER, Qlx.METHOD, Qlx.REFERENCING, Qlx.JSON, Qlx.SQL,
                Qlx.STATIC, Qlx.INSTANCE, Qlx.OVERRIDING, Qlx.CONSTRUCTOR))
            {
                if (Match(Qlx.AUTHORIZATION))
                {
                    Next();
                    Mustbe(Qlx.EQL);
                    Mustbe(Qlx.CURATED);
                    if (cx.db is not Transaction) throw new DBException("2F003");
                    if (cx.db.user == null || cx.db.user.defpos != cx.db.owner)
                        throw new DBException("42105").Add(Qlx.OWNER).Mix();
                    if (cx.parse == ExecuteStatus.Obey)
                    {
                        var pc = new Curated(cx.db.nextPos, cx.db);
                        cx.Add(pc);
                    }
                    return Executable.Empty;
                }
                else if (Match(Qlx.TIMEOUT))
                {
                    Next();
                    Mustbe(Qlx.EQL);
                    if (cx.db.user == null || cx.db.user.defpos != cx.db.owner)
                        throw new DBException("42105").Add(Qlx.OWNER).Mix();
                    Mustbe(Qlx.INTEGERLITERAL);
                    // ignore for now
                    return Executable.Empty;
                }
                else if (Match(Qlx.REFERENCING))
                {
                    cx.conn.refIdsToPos = true;
                    Next();
                    return Executable.Empty;
                }
                else if (Match(Qlx.JSON))
                {
                    cx.conn.json = true;
                    Next();
                    return Executable.Empty;
                }
                else if (Match(Qlx.SQL))
                {
                    cx.conn.json = false;
                    Next();
                    return Executable.Empty;
                }
                else if (Match(Qlx.TO))
                {
                    Next();
                    ParseSqlSet();
                    return Executable.Empty;
                }
            }
            var vb = ParseVarOrColumn(m + (DBObject.Scope, LexLp()));
            cx.Add(vb);
            if (Match(Qlx.COLON, Qlx.IS) && cx.binding[vb.defpos] is TNode tn)
            {
                Next();
                var ln = new Ident(this);
                Mustbe(Qlx.Id);
                if (cx._Ob(cx.role.dbobjects[ln.ident]) is not Table nt)
                    throw new DBException("42107", ln.ident);
                if (cx.parse == ExecuteStatus.Obey)
                {
                    nt += (Table.TableRows, nt.tableRows + (tn.defpos, tn.tableRow));
                    nt += (Table.LastData, cx.db.nextPos); // this needs more work
                    cx.db += nt;
                }
                return Executable.Empty;
            }
            Mustbe(Qlx.EQL);
            var va = ParseSqlValue(m + (DBObject._Domain, vb.domain));
            var sa = new AssignmentStatement(lp, vb, va);
            return (Executable)cx.Add(sa);
        }
        /// <summary>
        /// 	|	SET '(' Target { ',' Target } ')' '='  TypedValue .
        /// Target = 	id { '.' id } .
        /// </summary>
		Executable ParseMultipleAssignment()
        {
            Mustbe(Qlx.EQL);
            var ids = ParseIDList();
            var v = ParseSqlValue(BTree<long,object>.Empty);
            cx.Add(v);
            var ma = new MultipleAssignment(LexDp(), cx, ids, v);
            return (Executable)cx.Add(ma);
        }
        /// <summary>
        /// |	RETURN TypedValue
        /// |   FINISH
        /// </summary>
		Executable ParseReturn(BTree<long, object> m)
        {
            var ap = (long)(m[DBObject.Scope] ?? 0L);
            var xp = m[DBObject._Domain] as Domain?? Domain.Null;
            if (Match(Qlx.FINISH))
            {
                Next();
                cx.result = new FinishRowSet(cx);
                return EmptyStatement.Empty;
            }
            Next();
            QlValue re;
            var dp = cx.GetUid();
            var ep = -1L;
            var dm = xp;
            if (xp.kind == Qlx.CONTENT)
            {
                var on = cx.names;
                cx.names = cx.anames;
                ep = cx.GetUid();
                (var os,dm) = ParseSelectList(-1L,m+ (DBObject.Scope, LexDp())
                    +(DBObject._Domain, xp + (Domain.Kind, Qlx.ROW)));
                cx.names = on + cx.names;
                if (dm.aggs == CTree<long, bool>.Empty)
                    new ExplicitRowSet(ap, ep, cx, dm, BList<(long, TRow)>.Empty);
                else
                {
                    var ii = cx.GetUid();
                    var sd = dm.SourceRow(cx, dp); // this is what we will need
                    RowSet sr = new SelectRowSet(ap, ii, cx, dm, new ExplicitRowSet(ap, ep, cx, sd, BList<(long, TRow)>.Empty));
                    sr = ParseSelectRowSet(new BTree<long,object>(DBObject._Domain,sr)+(RowSet._Operands,os)); // this is what we will do with it
                    ep = sr.defpos;
                    dm = sd;
                }
                re = new SqlRow(dp, cx, dm);
            }
            else
                re = ParseSqlValue(m);
            cx.Add(re);
            var rs = new ReturnStatement(cx.GetUid(),cx,xp,re);
            if (cx.obs[cx.undefined.First()?.key()??-1L] is SqlReview x)
                throw new DBException("42108",x.name??"");
            cx.lastret = cx.obs[rs.defpos] as RowSet;
            if (dm != Domain.Content)
                rs += (DBObject._Domain, dm);
            if (ep >= 0)
                rs += (SqlInsert.Value, ep);
            else
                rs += (SqlInsert.Value, re.defpos);
            return (Executable)cx.Add(rs);
        }
        /// <summary>
		/// CaseStatement = 	CASE TypedValue { WHEN TypedValue THEN Statements }+ [ ELSE Statements ] END CASE
		/// |	CASE { WHEN QlValue THEN Statements }+ [ ELSE Statements ] END CASE .
        /// </summary>
        /// <returns>the Executable resulting from the parse</returns>
		Executable ParseCaseStatement(BTree<long, object> m)
        {
            Next();
            if (tok == Qlx.WHEN)
            {
                var ws = ParseWhenList(m);
                var ss = Executable.Empty;
                if (tok == Qlx.ELSE)
                {
                    Next();
                    ss = ParseStatements(m);
                }
                var e = new SearchedCaseStatement(LexDp(), ws, ss);
                Mustbe(Qlx.END);
                Mustbe(Qlx.CASE);
                cx.Add(e);
                return e;
            }
            else
            {
                var op = ParseSqlValue(m);
                var ws = ParseWhenList(m+(DBObject._Domain, op.domain));
                var ss = Executable.Empty;
                if (tok == Qlx.ELSE)
                {
                    Next();
                    ss = ParseStatements(m);
                }
                Mustbe(Qlx.END);
                Mustbe(Qlx.CASE);
                var e = new SimpleCaseStatement(LexDp(), op, ws, ss);
                cx.Add(e);
                cx.exec = e;
                return e;
            }
        }
        /// <summary>
        /// { WHEN QlValue THEN Statements }
        /// </summary>
        /// <returns>the tree of Whenparts</returns>
		BList<WhenPart> ParseWhenList(BTree<long, object> m)
        {
            var r = BList<WhenPart>.Empty;
            var dp = LexDp();
            while (tok == Qlx.WHEN)
            {
                Next();
                var c = ParseSqlValue(m+(DBObject._Domain,Domain.Bool));
                Mustbe(Qlx.THEN);
                r += new WhenPart(dp, c, ParseStatements(m));
            }
            return r;
        }
        LetStatement ParseLet()
        {
            var lp = LexDp();
            var ap = LexLp();
            var r = CTree<int,long>.Empty;
            var rs = CTree<long, Domain>.Empty;
            var sg = CTree<UpdateAssignment,bool>.Empty;
            while (tok == Qlx.LET || tok == Qlx.COMMA)
            {
                Next();
                if (tok == Qlx.VALUE)
                    r += ParseBindingVariableDefinitions(BTree<long,object>.Empty); // we expect just one
                else
                {
                    var id = new Ident(this);
                    Mustbe(Qlx.Id);
                    if (cx.Known(id.ident))
                        throw new DBException("42104", id.ident);
                    var vb = new QlValue(id, BList<Ident>.Empty, cx, Domain.Content);
                    cx.Add(id.ident, ap, vb);
                    Mustbe(Qlx.EQL);
                    var sv = ParseSqlValue(BTree<long,object>.Empty);
                    cx.Add(sv);
                    var sa = new UpdateAssignment(vb.defpos, sv.defpos);
                    vb += (DBObject._Domain, sv.domain);
                    cx.Add(vb);
                    r += ((int)r.Count, vb.defpos);
                    rs += (vb.defpos, sv.domain);
                    sg += (sa, true);
                }
            }
            var dm = (r==CTree<int,long>.Empty)?Domain.TableType:new Domain(-1L,cx,Qlx.TABLE,rs,r);
            var ls = new LetStatement(lp, new BTree<long, object>(RowSet.Assig,sg)+(DBObject._Domain,dm));
            cx.Add(ls);
            return ls;
        }
        OrderAndPageStatement ParseOrderAndPage(BTree<long,object> m)
        {
            var lp = LexDp();
            RowSet rs = cx.result as RowSet??throw new DBException("42000");
            m += (QueryStatement.Result, rs.defpos);
            if (tok == Qlx.ORDER)
            {
                var os = ParseOrderClause(rs,rs.ordSpec,m);
                m += (RowSet.RowOrder, os);
            }
            if (Match(Qlx.OFFSET,Qlx.SKIP))
            {
                Next();
                var so = ParseSqlValue(m+(DBObject._Domain, Domain.Int));
                cx.Add(so);
                m += (RowSetSection.Offset, so.Eval(cx).ToInt() ?? 0);
            }
            if (Match(Qlx.FETCH))
                Next();
            if (Match(Qlx.LIMIT))
            {
                Next();
                var so = ParseSqlValue(m+(DBObject._Domain, Domain.Int));
                cx.Add(so);
                var ln = so.Eval(cx).ToInt() ?? 0;
                if (ln < 0) throw new DBException("22G02").ISO();
                m += (RowSetSection.Size, ln);
            }
            else if (Match(Qlx.FIRST))
                m += (RowSetSection.Size, FetchFirstClause());
            var ls = new OrderAndPageStatement(lp, m);
            cx.Add(ls);
            return ls;
        }
        FilterStatement ParseFilter()
        {
            if (Match(Qlx.FILTER))
                Next();
            var lp = LexDp();
            var m = BTree<long, object>.Empty;
            Domain dm = cx.result ?? Domain.Row; 
            if (ParseWhereClause(m) is CTree<long,bool> wh)
                m += (RowSet._Where, wh);
            var ls = new FilterStatement(lp, m);
            cx.Add(ls);
            return ls;
        }
        /// <summary>
		/// ForStatement =	Label FOR [ For_id AS ][ id CURSOR FOR ] QueryExpression DO Statements END FOR [Label_id] .
        /// </summary>
        /// <param name="n">the label</param>
        /// <param name="xp">The type of the test expression</param>
        /// <returns>the Executable valueType of the parse</returns>
        Executable ParseForStatement(BTree<long, object> m)
        {
            var n = m[Executable.Label] as string;
            var lp = LexDp();
            Next();
            Ident c = new(DBObject.Uid(lp), lp);
            var d = 1; // depth
            if (tok != Qlx.SELECT) // GQL for statement
            {
                c = new Ident(this);
                Mustbe(Qlx.Id);
                if (cx.names.Contains(c.ident))
                    throw new DBException("42014", c.ident);
                cx.names += (c.ident, (LexLp(), c.uid));
                if (tok==Qlx.IN)
                {
                    Next();
                    var fv = new QlValue(c, BList<Ident>.Empty, cx, Domain.Content);
                    var fl = ParseSqlValue(m);
                    var fd = ((fl.domain.kind == Qlx.ARRAY) ? fl.domain.elType : fl.domain)??Domain.Content;
                    fv += (DBObject._Domain, fd);
                    cx.Add(fv);
                    var cc = -1L;
                    var op = Qlx.NO;
                    if (tok==Qlx.WITH)
                    {
                        Next();
                        op = Mustbe(Qlx.ORDINALITY, Qlx.OFFSET);
                        c = new Ident(this);
                        Mustbe(Qlx.Id);
                        cx.names += (c.ident, (LexLp(), c.uid));
                        cc = cx.Add(new QlValue(c, BList<Ident>.Empty, cx, Domain.Int)).defpos;
                    }
                    var xf = ParseStatement(m);
                    var r = (Executable)cx.Add(new ForStatement(lp, fv, fl, op, cc, xf, cx));
                    return r;
                }
                if (Match(Qlx.CURSOR))
                {
                    Next();
                    Mustbe(Qlx.FOR);
                }
                else
                {
                    Mustbe(Qlx.AS);
                    if (tok != Qlx.SELECT)
                    {
                        Mustbe(Qlx.Id);
                        Mustbe(Qlx.CURSOR);
                        Mustbe(Qlx.FOR);
                    }
                }
            }
            var ss = ParseSelectStatement(m); // use ambient declarations
            d = Math.Max(d, ss.depth + 1);
            var cs = (RowSet?)cx.obs[ss.result] ?? throw new DBException("42000", "CursorSpec");
            var sawDo = Match(Qlx.DO);
            if (sawDo) Next();
            var xs = ParseStatements(m);
            m += (ForSelectStatement.ForVn, c.ident);
            m += (ForSelectStatement.Sel, cs.defpos);
            m += (ConditionalStatement.Then, xs);
            var fs = new ForSelectStatement(lp, m) + (DBObject._Depth, d);
            if (sawDo) { Mustbe(Qlx.END); Mustbe(Qlx.FOR); }
            if (tok == Qlx.Id)
            {
                if (n != null && n != lxr.val.ToString())
                    throw new DBException("42157", lxr.val.ToString(), n).Mix();
                Next();
            }
            return (Executable)cx.Add(fs);
        }
        Executable ParseCompositeQueryStatement(BTree<long, object> m)
        {
            var lp = LexDp();
            var lf = cx.result?? throw new DBException("42000", tok);
            lf += (ObInfo._Names, cx.names);
            cx.Add(lf);
            var tk = Mustbe(Qlx.EXCEPT,Qlx.INTERSECT,Qlx.UNION,Qlx.OTHERWISE);
            cx.binding = CTree<long, TypedValue>.Empty;
            cx.names = cx.anames;
            m += (QlValue.Left, lf.defpos);
            var rg = ParseStatement(m)??throw new DBException("42000");
            var cq = new CompositeQueryStatement(lp, cx, tk, lf.defpos, rg.defpos);
            var cr = cx.obs[cq.result] as RowSet ?? throw new PEException("PE50514");
            cr = cr as ExplicitRowSet
                ?? new ExplicitRowSet(cr.scope, cx.GetUid(), cx, lf, BList<(long, TRow)>.Empty);
            if (cr.defpos != cq.result)
            {
                cx.Add(cr);
                cq += (QueryStatement.Result, cr.defpos);
            }
            cx.names = lf.names;
            cx.result = cr;
            return (Executable)cx.Add(cq);
        }
        /// <summary>
        /// IfStatement = 	IF BooleanExpr THEN Statements { ELSEIF BooleanExpr THEN Statements } [ ELSE Statements ] END IF .
        /// </summary>
        /// <param name="xp">The type of the test expression</param>
        /// <returns>the Executable valueType of the parse</returns>
        Executable ParseIfThenElseStmt(BTree<long, object> m)
        {
            var lp = LexDp();
            var old = cx;
            Next();
            var se = ParseSqlValue(m+(DBObject._Domain, Domain.Bool));
            cx.Add(se);
            Mustbe(Qlx.THEN);
            var th = ParseStatements(m);
            var ei = CList<long>.Empty;
            while (Match(Qlx.ELSEIF))
            {
                var d = LexDp();
                Next();
                var s = ParseSqlValue(m+(DBObject._Domain, Domain.Bool));
                cx.Add(s);
                Mustbe(Qlx.THEN);
                Next();
                var t = ParseStatements(m);
                var e = new ConditionalStatement(d, s, t, CList<long>.Empty, EmptyStatement.Empty);
                cx.Add(e);
                ei += new CList<long>(e.defpos);
            }
            var el = EmptyStatement.Empty;
            if (tok == Qlx.ELSE)
            {
                Next();
                el = ParseStatements(m);
            }
            Mustbe(Qlx.END);
            Mustbe(Qlx.IF);
            var ife = new ConditionalStatement(lp, se, th, ei, el);
            cx = old;
            var r = (Executable)cx.Add(ife);
            return r;
        }
        Executable ParseConditionalStmt(BTree<long, object> m)
        {
            var lp = LexDp();
            var old = cx;
            Next();
            var se = ParseSqlValue(m+(DBObject._Domain, Domain.Bool));
            cx.Add(se);
            Mustbe(Qlx.THEN);
            var th = ParseStatement(m);
            var w030 = th.gql;
            m += (DBObject.Gql,th.gql); // for WG3:GYD-030 now apply this value to all branches
            var ei = CList<long>.Empty;
            while (Match(Qlx.ELSEIF))
            {
                var d = LexDp();
                Next();
                var s = ParseSqlValue(m+(DBObject._Domain, Domain.Bool));
                cx.Add(s);
                Mustbe(Qlx.THEN);
                Next();
                var t = ParseStatement(m).Check(w030);
                var e = new ConditionalStatement(d, s, t, CList<long>.Empty, EmptyStatement.Empty);
                cx.Add(e);
                ei += e.defpos;
            }
            Executable el = EmptyStatement.Empty;
            if (tok == Qlx.ELSE)
            {
                Next();
                el = ParseStatement(m);
            }
            if (Match(Qlx.END))
            {
                Next();
                Mustbe(Qlx.IF);
            }
            var ife = new ConditionalStatement(lp, se, th, ei, el);
            cx = old;
            var r = (Executable)cx.Add(ife);
            return r;
        }
        /// <summary>
        /// Statements = 	Statement { [';'|NEXT|] Statement } .
        /// Semicolons|NEXT separate sequences, and discard the bindings from the previous sequence
        /// </summary>
        /// <returns>a list of lists of the statements found</returns>
        internal Executable ParseStatements(BTree<long, object> m)
        {
            var ap = (long)(m[DBObject.Scope] ?? -1L);
            var lp = LexDp();
            var s = CList<long>.Empty;
            var ox = cx.result;
            for (var b = cx.names.First(); b != null; b = b.Next())
                if (b.value().Item2 is long p && p > 0 && (cx.obs[p]?.Defined() != false)
                    && (b.value().Item1 < ap || p > Transaction.HeapStart))
                    cx.anames += (b.key(), b.value());
            var ls = Executable.Empty;
            if (Match(Qlx.JSON)) throw new DBException("42000");
            while (StartStatement() && !Match(Qlx.UNTIL,Qlx.EOF))
            {
                if (ParseStatement(m + (DBObject.Scope,lp)) is not Executable b)
                    throw new DBException("42161", "statement");
                if (b is QueryStatement qs && cx.result is null)
                {
                    if (cx.parse==ExecuteStatus.Obey)
                        b._Obey(cx);
                    cx.result = b.domain;
                    ls = qs;
                }
                if (b is not EmptyStatement)
                {
                    b = (Executable)cx.Add(b);
                    s += b.defpos;
                    BindingAggs(s);
                    ls = b;
                }
                if (Match(Qlx.SEMICOLON, Qlx.NEXT))
                {
                    Next();
                    cx.result = ox;
                }
            }
            if (s.Count > 1)
            {
                var ns = new NestedStatement(cx.GetUid(), cx, s, m);
                if (cx.result is not null)
                    ns += (QueryStatement.Result, cx.result.defpos);
                ls = ns;
            }
            if (m[Executable.UseGraph] is string sg && cx.role.catalog[sg] is TGraph uq 
                && tok==Qlx.AS && (lxr.ch=='/' || lxr.ch=='.'))
            {
                lxr.cat = true;
                Next();
                cx.graph = uq;
            }
            return (ls is EmptyStatement)?ls:(Executable)cx.Add(ls);
        }
        void BindingAggs(CList<long> s)
        {
            BindingRowSet? bs = null;
            for (var b = s.First(); b != null; b = b.Next())
                if (cx.obs[b.value()] is Executable e)
                {
                    if (e is MatchStatement ms)
                        bs = cx.obs[ms.bindings] as BindingRowSet;
                    if (bs is not null && e is QueryStatement qs && cx.obs[qs.result] is RowSet qr)
                    {
                        if (qr is OrderedRowSet os && cx.obs[os.source] is RowSet ss)
                            qr = ss;
                        var ba = CTree<long, bool>.Empty;
                        var gc = CTree<int, long>.Empty;
                        var gs = CTree<long, Domain>.Empty;
                        for (var c = qr.aggs.First(); c != null; c = c.Next())
                            if ((cx.obs[c.key()] as QlValue)?.KnownBy(cx, bs) == true)
                                ba += (c.key(), true);
                        for (var c = qr.groupCols.First(); c != null; c = c.Next())
                            if (c.value() is long p && cx.obs[p] is QlValue qg && qg.KnownBy(cx, bs))
                            {
                                gc += ((int)gc.Count, p);
                                gs += (p, qg.domain);
                            }
                        if (gs != CTree<long, Domain>.Empty)
                        {
                            var gd = new Domain(cx.GetUid(), cx, Qlx.ROW, gs, gc);
                            bs = bs + (RowSet.GroupCols, gd) + (RowSet.Groupings, new CList<long>(gd.defpos));
                        }
                        cx.Add(bs + (Domain.Aggs, ba));
                    }
                }
        }
        /// <summary>
        /// traverse a comma-separated variable tree
        /// </summary>
        /// <returns>the tree</returns>
		CList<long> ParseTargetList(BTree<long, object> m)
        {
            bool b = (tok == Qlx.LPAREN);
            if (b)
                Next();
            var r = CList<long>.Empty;
            for (; ; )
            {
                var v = ParseVarOrColumn(m);
                cx.Add(v);
                r += v.defpos;
                if (tok != Qlx.COMMA)
                    break;
                Next();
            }
            if (b)
                Mustbe(Qlx.RPAREN);
            return r;
        }
        /// <summary>
        /// parse a dotted identifier chain. Watch for pseudo TableColumns
        /// CHECK ROW PARTITION VERSIONING PROVENANCE TYPE_URI SYSTEM_TIME PERCENT AT PERIOD
        /// The valueType will get classified as variable or ident
        /// during the Analysis stage Selects when things get setup
        /// </summary>
        /// <param name="ppos">the lexer position</param>
        /// <returns>an sqlName </returns>
        QlValue ParseVarOrColumn(BTree<long, object> m)
        {
            var ap = LexLp();
            var xp = m[DBObject._Domain] as Domain ?? Domain.Content;
            var tb = cx.obs[(long)(m[DBObject._From] ?? -1L)];
            var f = (long)(m[DBObject.Scope] ?? -1L);
            Match(Qlx.SYSTEM_TIME, Qlx.SECURITY);
            if (tok == Qlx.SECURITY)
            {
                if (cx.db.user?.defpos != cx.db.owner)
                    throw new DBException("42105").Add(Qlx.OWNER);
                var sp = LexDp();
                Next();
                return (QlValue)cx.Add(new SqlFunction(ap,sp, cx, Qlx.SECURITY, null, null, null, Qlx.NO));
            }
            if (Match(Qlx.PARTITION, Qlx.REF, Qlx.VERSIONING, Qlx.CHECK,
                Qlx.SYSTEM_TIME, Qlx.LAST_DATA, Qlx.AT, Qlx.PERCENT, Qlx.PERIOD))
            {
                QlValue ps = new SqlFunction(ap,LexDp(), cx, tok, null, null, null, Qlx.NO);
                Next();
                if (tok == Qlx.LPAREN && ((SqlFunction)ps).domain.kind == Qlx.VERSIONING)
                {
                    var vp = LexDp();
                    Next();
                    if (tok == Qlx.SELECT)
                    {
                        var cs = ParseSelectStatement(m);
                        Mustbe(Qlx.RPAREN);
                        var sv = (QlValue)cx.Add(new QlValueQuery(vp, cx,
                            (RowSet?)cx.obs[cs.result] ?? throw new DBException("42000", "Version"), 
                            xp, cs.defpos));
                        ps += (cx, QlValue.Val, sv.defpos);
                    }
                    else
                        Mustbe(Qlx.RPAREN);
                }
                return (QlValue)cx.Add(ps);
            }
            var ttok = tok;
            var (ic, il) = ParseIdentChain(true); // stopping at VERSIONING
            var lp = LexDp();
            if (tok == Qlx.LPAREN)
            {
                var fl = (lxr.prevval is TChar pt) ? (pt.value == "FIRST") ? Qlx.START
                    : (pt.value == "LAST") ? Qlx.END : Qlx.NO : Qlx.NO;
                Next();
                var ps = CList<long>.Empty;
                if (tok != Qlx.RPAREN)
                    ps = ParseSqlValueList(BTree<long,object>.Empty);
                Mustbe(Qlx.RPAREN);
                var n = cx.db.Signature(cx,ps);
                if (ic.Length == 0 || ic[ic.Length - 1] is not Ident pn)
                    throw new DBException("42000", "Signature");
                if (ic.Length == 1)
                {
                    var pr = cx.GetProcedure(LexDp(), pn.ident, n);
                    if (pr == null && (cx._Ob(cx.role.dbobjects[pn.ident])
                        ?? tb ?? StandardDataType.Get(ttok)) is Domain ut && ut != Domain.Content)
                    {
                        cx.Add(ut);
                        var oi = ut.infos[cx.role.defpos];
                        var ml = oi?.methodInfos[pn.ident];
                        if (cx._Ob(ml?[n] ?? -1L) is Method me)
                            return (QlValue)cx.Add(new SqlConstructor(lp, cx, me, ps));
                        if (ut.Length == ps.Length)
                            return (QlValue)cx.Add(new SqlDefaultConstructor(pn.uid, cx, ut, ps));
                        throw new DBException((ps.Length < ut.Length) ? "42109" : "42110", pn.ident);
                    }
                    if (pr == null) // must be a constructor for a type we know
                        throw new DBException("42107", ic.ident);
                    return (QlValue)cx.Add(new SqlProcedureCall(lp, cx, pr, ps));
                }
                else if (ic.Prefix(ic.Length - 2) is Ident pf)
                {
                    var qo = Identify(pf, il, Domain.Null);
                    if (fl != Qlx.NO)
                    {
                        if (qo.domain.elType == null)
                            if (m[MatchStatement.GDefs] is CTree<long,TGParam> tgs
                                && tgs[cx.names[pf.sub?.ident??""].Item2]?.type.HasFlag(TGParam.Type.Group) == true)
                                qo = cx.Add(qo+(DBObject._Domain, new Domain(-1L, Qlx.ARRAY, qo.domain)));
                            else throw new DBException("22000");
                        return new SqlFunction(lp, cx.GetUid(), cx, fl, (QlValue)qo, null, null, Qlx.NO);
                    }
                    if (qo is TableRowSet ts && cx._Ob(ts.target) is UDType ut
                        && ut.infos[cx.role.defpos] is ObInfo ui
                        && cx._Ob(ui.methodInfos[pn.ident]?[n] ?? -1L) is Method me
                        && me.methodType == PMethod.MethodType.Instance)
                    {
                        var cu = (QlValue)cx.Add(new SqlCursor(cx.GetUid(), ts, ""));
                        return (QlValue)cx.Add(new SqlMethodCall(lp, cx, me, ps, cu));
                    }
                    var vr = (QlValue)qo;
                    cx.undefined += (lp, cx.sD);
                    return (QlValue)cx.Add(new SqlMethodCall(lp, cx, ic.sub?.ident ?? "", ps, vr));
                }
            }
            var ob = Identify(ic, il, xp, f);
            if (ob is not QlValue)
            {
                var np = (long)(m[DBObject._From] ?? -1L);
                if (ob is TableColumn tc)
                    ob = new QlInstance(ic, cx, np, tc.defpos);
                else if (cx.bindings.Contains(ob.defpos))
                    ob = new QlInstance(ic, cx, np, ob.defpos);
                else
                    throw new DBException("42112", ic.ident);
            }
            return (QlValue)ob;
        }
        /// <summary>
        /// In graph dotted expressions we can't have more than one (top) unknown/unbound identifier:
        /// anything else will be field names (when eventually matched), a pseudo, or already known. 
        /// When we get to field subtypes this could be found at match time. 
        /// In LET expressions, the top can be a new unbound variable, 
        /// then all must be field names of known or to be matched types. 
        /// Everything on the right hand side must be field names of visible nodes or of the top identifier. 
        /// The above RHS considerations apply to everything in WHERE conditions or field constraints, 
        /// while the LHS rules apply to binding variables.
        /// So: during parsing, we limit the number of unbound fields that can occur in an identifier chain; 
        /// (SQL unbounded, GQL 0 or 1), and have an expectation of what sort of thing can match: 
        /// Content: Sql case: no expectations on identifier chains,
	    /// QlValue: a value of a column in a given(ambient or specified) row type: String -> SqlField -> TypedValue,
	    /// GqlLabel: a name of a given type or one of its subtypes: String -> Domain -> TSubType, 
	    /// TableColumn: a column name in a given type: String -> TChar, 
	    /// Domain: an ordering domain for a given row type: String -> TTypeSpec.
        /// </summary>
        /// <param name="ic">The identifier chain</param>
        /// <param name="il">The identifier chain as a list</param>
        /// <param name="xp">The ambient or expected type with SqlFunction.Mod to distinguish the above cases</param>
        /// <returns>The new object</returns>
        /// <exception cref="PEException"></exception>
        DBObject Identify(Ident ic, BList<Ident> il, Domain xp, long f=-1L)
        {
            if (cx.user == null)
                throw new DBException("42105").Add(Qlx.USER);
            // See SourceIntro.docx section 6.1.2
            // we look up the identifier chain ic
            // and perform 6.1.2 (2) if we find anything
            var len = ic.Length;
            var (pa, sub) = cx.Lookup(ic, f);
            // pa is the object that was found, or null
            if (pa is not null && sub is null)
                return pa;
            var m = sub?.Length ?? 0;
            if (pa is QlInstance sc && cx._Ob(sc.sPos) is TableColumn tc
                && cx._Ob(tc.tabledefpos) is Table nt && sub != null)
            {
                cx.AddDefs(ic.lp,nt);
                var sb = Identify(sub, il - 0, xp, f);
                sb += (DBObject._From, pa.defpos);
                return sb;
            }
            if (pa is QlValue pp && pp.domain.kind == Qlx.PATH && sub is not null)
            {
                var pf = (GqlNode)Identify(sub, BList<Ident>.Empty, Domain.Content, f);
                return new SqlValueExpr(sub, cx, Qlx.PATH, pp, pf, Qlx.NO);
            }
            if (pa is QlValue sv && sv.domain.infos[cx.role.defpos] is ObInfo si && ic.sub is not null
                && cx._Ob(si.names[ic.sub.ident].Item2) is TableColumn tc1)
            {
                var co = new QlInstance(ic.sub, cx, sv.defpos, tc1);
                var nc = new SqlValueExpr(ic, cx, Qlx.DOTTOKEN, sv, co, Qlx.NO);
                return nc;
            }
            if (pa is QlValue sv1 && cx._Ob(sv1.domain.defpos) is Table tt && sub is not null)
            {
                var dm = tt.representation[tt.names[sub.ident].Item2] ?? Domain.Content;
                var co = new SqlField(sub, cx, -1, sv1.defpos, dm, sv1.defpos);
                return cx.Add(co);
            }
            if (pa is QlValue sr && sr.domain.kind==Qlx.REF 
                && cx.db.objects[sr.domain.elType?.defpos??-1L] is Domain rd
                && sub != null
                && rd.infos[cx.role.defpos] is ObInfo ri && ri.names.Contains(sub.ident))
            {
                var tg = ri.names[sub.ident].Item2;
                var dm = rd.representation[tg] ?? Domain.Content;
                var co = new SqlField(sub, cx, -1, f, dm, sr.defpos);
                return cx.Add(co);
            }
            if (cx.bindings.Contains(ic.uid)) // a binding or local variable
                return new QlValue(ic.uid, cx.obs[ic.uid]?.mem??BTree<long,object>.Empty+(ObInfo.Name,ic.ident));
            // if sub is non-zero there is a new chain to construct
            var nm = len - m;
            DBObject? ob = null;
            // nm is the position  of the first such in the chain ic
            // create the missing components if any (see 6.1.2 (1))
            for (var i = nm; i < len; i++)
                if (ic[i] is Ident c)
                {// the ident of the component to create
                    if (i == len - 1)
                    {
                        if (cx.names[ic.ident].Item2 is long px && px>0
                            && cx.obs[px]?.domain is Domain ut && ic[1] is Ident ip 
                            && ut.names.Contains(ip.ident))
                        {
                            var pb = cx.obs[px] ?? new QlValue(new Ident(ic.ident, px), il, cx, xp);
                            cx.Add(pb);
                            ob = new SqlField(ic.uid, c.ident, -1, pb.defpos, xp, pb.defpos);
                            cx.Add(ob);
                        }                         
                        else if (cx.parsingGQL!=Context.ParsingGQL.No)
                        {
                            ob = cx.Add(new QlValue(c, il, cx, 
                                lxr.tgg.HasFlag(TGParam.Type.Group)?new Domain(-1L,Qlx.ARRAY,xp):xp));
                            cx.bindings += (c.uid, ob.domain);
                        }
                        else
                        {
                            for (var b = cx.bindings.First(); b != null && ob is null; b = b.Next())
                                if (cx.obs[b.key()] is GqlNode g && g.name == ic[i - 1]?.ident
                                    && g.domain.names[c.ident].Item2 is long pb && pb > 0
                                    && cx._Ob(pb) is DBObject po)
                                    ob = new SqlField(ic.uid, c.ident, -1, b.key(), po.domain, b.key());
                            ob ??= new SqlReview(c, ic, il, cx, xp) ?? throw new PEException("PE1561");
                            cx.Add(ob);
                        }


                        pa = ob;
                    }
                    else
                        new ForwardReference(c, il, cx);
                }
            if (pa == null)
                throw new PEException("PE1562");
            if (pa.defpos >= Transaction.Executables && ic.uid < Transaction.Executables)
            {
                var nv = pa.Relocate(ic.uid);
                cx.Replace(pa, nv);
                return nv;
            }
            return pa;
        }
        /// <summary>
        /// Parse an identifier
        /// </summary>
        /// <returns>the Ident</returns>
        Ident ParseIdent(bool stdfns = false)
        {
            var c = new Ident(this);
            if (stdfns && StartStdFunctionRefs())
                Next();
            else
                Mustbe(Qlx.Id, Qlx.PARTITION, Qlx.REF, Qlx.VERSIONING, Qlx.CHECK,
                    Qlx.SYSTEM_TIME);
            return c;
        }
        /// <summary>
        /// Parse a IdentChain
        /// </summary>
        /// <returns>the Ident</returns>
		(Ident, BList<Ident>) ParseIdentChain(bool stdfns=false, BList<Ident>? il = null)
        {
            il ??= BList<Ident>.Empty;
            var left = ParseIdent(stdfns);
            il += left;
            if (tok == Qlx.DOTTOKEN)
            {
                Next();
                if (!Match(Qlx.Id)) // allow VERSIONING etc to follow - see  ParseVarOrColum
                    return (left, il);
                (var sub, il) = ParseIdentChain(false,il);
                left = new Ident(left, sub);
            }
            return (left, il);
        }
        /// <summary>
		/// LoopStatement =	Label LOOP Statements END LOOP .
        /// </summary>
        /// <param name="n">the label</param>
        /// <param name="xp">The type of the test expression</param>
        /// <returns>the Executable valueType of the parse</returns>
		Executable ParseLoopStatement(BTree<long, object> m)
        {
            var ls = new LoopStatement(LexDp(), m);
            Next();
            ls += (NestedStatement.Stms, ParseStatements(m));
            Mustbe(Qlx.END);
            Mustbe(Qlx.LOOP);
            if (tok == Qlx.Id && m[Executable.Label] is string n && n == lxr.val.ToString())
                Next();
            return (Executable)cx.Add(ls);
        }
        /// <summary>
		/// While =		Label WHILE QlValue DO Statements END WHILE .
        /// </summary>
        /// <param name="n">the label</param>
        /// <param name="xp">The type of the test expression</param>
        /// <returns>the Executable valueType of the parse</returns>
        Executable ParseSqlWhile(BTree<long, object> m)
        {
            var xp = cx.result ?? Domain.Null;
            var ws = new WhileStatement(LexDp(),m);
            var old = cx; // new SaveContext(lxr, ExecuteStatus.Parse);
            Next();
            var s = ParseSqlValue(m+(DBObject._Domain, Domain.Bool));
            cx.Add(s);
            ws += (ConditionalStatement.Search, s.defpos);
            Mustbe(Qlx.DO);
            ws += (cx, WhileStatement.What, ParseStatements(m));
            Mustbe(Qlx.END);
            Mustbe(Qlx.WHILE);
            if (tok == Qlx.Id && m[Executable.Label] is string n && n == lxr.val.ToString())
                Next();
            cx = old; // old.Restore(lxr);
            cx.exec = ws;
            return (Executable)cx.Add(ws);
        }
        /// <summary>
		/// Repeat =		Label REPEAT Statements UNTIL BooleanExpr END REPEAT .
        /// </summary>
        /// <param name="n">the label</param>
        /// <param name="xp">The object type of the test expression</param>
        /// <returns>the Executable valueType of the parse</returns>
        Executable ParseRepeat(BTree<long, object> m)
        {
            var rs = new RepeatStatement(LexDp(),m);
            Next();
            rs += (cx, WhileStatement.What, ParseStatements(m).defpos);
            Mustbe(Qlx.UNTIL);
            var s = ParseSqlValue(m+(DBObject._Domain, Domain.Bool));
            cx.Add(s);
            rs += (ConditionalStatement.Search, s.defpos);
            Mustbe(Qlx.END);
            Mustbe(Qlx.REPEAT);
            var n = m[Executable.Label] as string ?? "";
            if (tok == Qlx.Id && n != null && n == lxr.val.ToString())
                Next();
            cx.exec = rs;
            return (Executable)cx.Add(rs);
        }
        /// <summary>
        /// Parse a break or leave statement
        /// </summary>
        /// <returns>the Executable valueType of the parse</returns>
        Executable ParseBreakLeave()
        {
            Match(Qlx.BREAK, Qlx.LEAVE);
            Qlx s = tok;
            Ident? n = null;
            Next();
            if (s == Qlx.LEAVE && tok == Qlx.Id)
            {
                n = new Ident(this);
                Next();
            }
            return (Executable)cx.Add(new BreakStatement(LexDp(), n?.ident));
        }
        /// <summary>
        /// Parse an iterate statement
        /// </summary>
        /// <param name="f">The procedure whose body is being defined if any</param>
        /// <returns>the Executable valueType of the parse</returns>
        Executable ParseIterate()
        {
            Next();
            var n = new Ident(this);
            Mustbe(Qlx.Id);
            return (Executable)cx.Add(new IterateStatement(LexDp(), n.ident));
        }
        /// <summary>
        /// |	SIGNAL (id|SQLSTATE [VALUE] string) [SET item=Value {,item=Value} ]
        /// |   RESIGNAL [id|SQLSTATE [VALUE] string] [SET item=Value {,item=Value} ]
        /// </summary>
        /// <returns>the Executable valueType of the parse</returns>
		Executable ParseSignal()
        {
            Qlx s = tok;
            TypedValue n;
            Next();
            if (tok == Qlx.Id)
            {
                n = lxr.val;
                Next();
            }
            else
            {
                Mustbe(Qlx.SQLSTATE);
                if (tok == Qlx.VALUE)
                    Next();
                n = lxr.val;
                Mustbe(Qlx.CHARLITERAL);
            }
            var r = new SignalStatement(LexDp(), n.ToString()) + (SignalStatement.SType, s);
            if (tok == Qlx.SET)
            {
                Next();
                for (; ; )
                {
                    Match(Qlx.CLASS_ORIGIN, Qlx.SUBCLASS_ORIGIN, Qlx.CONSTRAINT_CATALOG,
                        Qlx.CONSTRAINT_SCHEMA, Qlx.CONSTRAINT_NAME, Qlx.CATALOG_NAME,
                        Qlx.SCHEMA_NAME, Qlx.TABLE_NAME, Qlx.COLUMN_NAME, Qlx.CURSOR_NAME,
                        Qlx.MESSAGE_TEXT);
                    var k = tok;
                    Mustbe(Qlx.CLASS_ORIGIN, Qlx.SUBCLASS_ORIGIN, Qlx.CONSTRAINT_CATALOG,
                        Qlx.CONSTRAINT_SCHEMA, Qlx.CONSTRAINT_NAME, Qlx.CATALOG_NAME,
                        Qlx.SCHEMA_NAME, Qlx.TABLE_NAME, Qlx.COLUMN_NAME, Qlx.CURSOR_NAME,
                        Qlx.MESSAGE_TEXT);
                    Mustbe(Qlx.EQL);
                    var sv = ParseSqlValue(BTree<long,object>.Empty);
                    cx.Add(sv);
                    r += (cx, SignalStatement.SetList, r.setlist + (k, sv.defpos));
                    if (tok != Qlx.COMMA)
                        break;
                    Next();
                }
            }
            cx.exec = r;
            return (Executable)cx.Add(r);
        }
        /// <summary>
		/// Open =		OPEN id .
        /// </summary>
        /// <returns>the Executable valueType of the parse</returns>
 		Executable ParseOpenStatement()
        {
            Next();
            var o = new Ident(this);
            Mustbe(Qlx.Id);
            return (Executable)cx.Add(new OpenStatement(LexDp(),
                cx.Get(o, Domain.TableType) as SqlCursor
                ?? throw new DBException("34000", o.ToString())));
        }
        /// <summary>
		/// Close =		CLOSE id .
        /// </summary>
        /// <returns>The Executable valueType of the parse</returns>
		Executable ParseCloseStatement()
        {
            Next();
            var o = new Ident(this);
            Mustbe(Qlx.Id);
            return (Executable)cx.Add(new CloseStatement(LexDp(),
                cx.Get(o, Domain.TableType) as SqlCursor
                ?? throw new DBException("34000", o.ToString())));
        }
        /// <summary>
		/// Fetch =		FETCH Cursor_id INTO VariableRef { ',' VariableRef } .
        /// </summary>
        /// <returns>The Executable valueType of the parse</returns>
        Executable ParseFetchStatement(BTree<long, object> m)
        {
            if (Match(Qlx.FETCH))
                Next();
            var dp = LexDp();
            var how = Qlx.NEXT;
            QlValue? where = null;
            if (Match(Qlx.NEXT, Qlx.PRIOR, Qlx.FIRST,
                Qlx.LAST, Qlx.ABSOLUTE, Qlx.RELATIVE))
            {
                how = tok;
                Next();
            }
            if (how == Qlx.ABSOLUTE || how == Qlx.RELATIVE)
                where = ParseSqlValue(m+(DBObject._Domain,Domain.Int));
            if (tok == Qlx.FROM)
                Next();
            var o = new Ident(this);
            Mustbe(Qlx.Id);
            var fs = new FetchStatement(dp,
                cx.Get(o, Domain.TableType) as SqlCursor
                ?? throw new DBException("34000", o.ToString()),
                how, where);
            Mustbe(Qlx.INTO);
            fs += (FetchStatement.Outs, ParseTargetList(m));
            return (Executable)cx.Add(fs);
        }
        /// <summary>
        /// [ TriggerCond ] (Call | (BEGIN ATOMIC Statements END)) .
		/// TriggerCond = WHEN '(' QlValue ')' .
        /// </summary>
        /// <returns>a TriggerAction</returns>
        internal long ParseTriggerDefinition(PTrigger trig)
        {
            long oldStart = cx.parseStart; // safety
            cx.parse = ExecuteStatus.Parse;
            cx.parseStart = LexDp();
            var op = cx.parse;
            var tn = cx.NameFor(trig.target) ?? throw new DBException("42000");
            var fn = new Ident(tn, LexDp());
            var tb = cx._Ob(trig.target) as Table
                ?? throw new PEException("PE1562");
            tb = (Table)cx.Add(tb);
            cx.Add(tb.framing);
            var fm = tb.RowSets(fn, cx, tb, fn.uid, 0L);
            trig.from = fm.defpos;
            trig.dataType = fm;
            var tg = new Trigger(trig, cx.role);
            cx.Add(tg); // incomplete version for parsing
            var ro = cx.role;
            var oa = cx.anames;
            if (trig.oldTable != null)
            {
                var tt = (TransitionTable)cx.Add(new TransitionTable(trig.oldTable, true, cx, fm, tg));
                var nix = tt.defpos;
                cx.anames += (trig.oldTable.ident, (LexLp(), nix));
                cx.db += tt;
            }
            if (trig.oldRow != null)
            {
                var so = new SqlOldRow(trig.oldRow, cx, fm);
                cx.Add(so);
                cx.binding += (trig.oldRow.uid, new TTypeSpec(tb.name,fm));
                cx.anames += (trig.oldRow.ident, (trig.oldRow.lp,so.defpos));
            }
            if (trig.newTable != null)
            {
                var tt = (TransitionTable)cx.Add(new TransitionTable(trig.newTable, true, cx, fm, tg));
                var nix = tt.defpos;
                cx.anames += (trig.newTable.ident, (LexLp(), nix));
                cx.db += tt;
            }
            if (trig.newRow != null)
            {
                var sn = new SqlNewRow(trig.newRow, cx, fm);
                cx.Add(sn);
                cx.binding += (trig.newRow.uid, new TTypeSpec(tb.name,fm));
                cx.anames += (trig.newRow.ident, (trig.newRow.lp, sn.defpos));
            }
            var on = cx.names;
            for (var b = trig.dataType.rowType.First(); b != null; b = b.Next())
                if (b.value() is long p && cx.NameFor(p) is string n)
                {
                    var px = p;
                    cx.names += (n, (LexLp(), px));
                }
            QlValue? when = null;
            Executable? act;
            if (tok == Qlx.WHEN)
            {
                Next();
                when = ParseSqlValue(new BTree<long,object>(DBObject._Domain,Domain.Bool));
            }
            if (Match(Qlx.BEGIN, Qlx.LBRACE))
            {
                var st = tok;
                Next();
                if (Match(Qlx.ATOMIC)) 
                    Next();
                var cs = new NestedStatement(LexDp(), cx, CList<long>.Empty,
                    BTree<long,object>.Empty);
                var et = (st == Qlx.BEGIN) ? Qlx.END : Qlx.RBRACE;
                if (Match(Qlx.TRANSACTION))
                    throw new DBException("22G01", "Nested transactions are not supported").ISO();
                var rr = CList<long>.Empty;
                while (tok != et && StartStatement() 
                    && ParseStatement(BTree<long,object>.Empty) is Executable a)
                {
                    rr += cx.Add(a).defpos;
                    if (Match(Qlx.SEMICOLON, Qlx.NEXT))
                        Next();
                }
                Mustbe(et);
                cs += (cx, NestedStatement.Stms, rr);
                act = cs;
            }
            else
                act = ParseStatements(new BTree<long,object>(Procedure.ProcBody,true)) ??
                    throw new DBException("42161", "statement");
            cx.Add(act);
            var r = (WhenPart)cx.Add(new WhenPart(LexDp(), when, act));
            trig.def = r.defpos;
            trig.framing = new Framing(cx, trig.nst);
            cx.Add(tg + (HandlerStatement.Action, r.defpos));
            cx.parseStart = oldStart;
            cx.names = on;
            cx.result = null;
            cx.binding = CTree<long, TypedValue>.Empty;
            cx.parse = op;
            cx.anames = oa;
            return r.defpos;
        }
        /// <summary>
        /// |	CREATE TRIGGER id (BEFORE|AFTER) Event ON id [ RefObj ] Trigger
        /// RefObj = REFERENCING  { (OLD|NEW)[ROW|TABLE][AS] id } .
        /// Trigger = FOR EACH ROW ...
        /// </summary>
        /// <returns>the executable</returns>
        void ParseTriggerDefClause()
        {
            var op = cx.parse;
            cx.parse = ExecuteStatus.Compile;
            var nst = cx.db.nextStmt;
            var trig = new Ident(this);
            Mustbe(Qlx.Id);
            PTrigger.TrigType tgtype = 0;
            var w = Mustbe(Qlx.BEFORE, Qlx.INSTEAD, Qlx.AFTER);
            switch (w)
            {
                case Qlx.BEFORE: tgtype |= PTrigger.TrigType.Before; break;
                case Qlx.AFTER: tgtype |= PTrigger.TrigType.After; break;
                case Qlx.INSTEAD: Mustbe(Qlx.OF); tgtype |= PTrigger.TrigType.Instead; break;
            }
            tgtype = ParseTriggerHow(tgtype);
            var cls = BList<Ident>.Empty;
            var upd = (tgtype & PTrigger.TrigType.Update) == PTrigger.TrigType.Update;
            if (upd && Match(Qlx.OF))
            {
                Next();
                cls += new Ident(this);
                Mustbe(Qlx.Id);
                while (tok == Qlx.COMMA)
                {
                    Next();
                    cls += new Ident(this);
                    Mustbe(Qlx.Id);
                }
            }
            Mustbe(Qlx.ON);
            var tabl = new Ident(this);
            Mustbe(Qlx.Id);
            var tb = cx.GetObject(tabl.ident) as Table ?? throw new DBException("42107", tabl.ToString()).Mix();
            Ident? or = null, nr = null, ot = null, nt = null;
            if (Match(Qlx.REFERENCING))
            {
                Next();
                while (Match(Qlx.OLD,Qlx.NEW))
                {
                    if (tok == Qlx.OLD)
                    {
                        if ((tgtype & PTrigger.TrigType.Insert) == PTrigger.TrigType.Insert)
                            throw new DBException("42146", "OLD", "INSERT").Mix();
                        Next();
                        if (Match(Qlx.TABLE))
                        {
                            Next();
                            if (ot != null)
                                throw new DBException("42143", "OLD").Mix();
                            if (tok == Qlx.AS)
                                Next();
                            ot = new Ident(this);
                            Mustbe(Qlx.Id);
                            continue;
                        }
                        if (Match(Qlx.ROW))
                            Next();
                        if (or != null)
                            throw new DBException("42143", "OLD ROW").Mix();
                        if (tok == Qlx.AS)
                            Next();
                        or = new Ident(this);
                        Mustbe(Qlx.Id);
                    }
                    else
                    {
                        Mustbe(Qlx.NEW);
                        if ((tgtype & PTrigger.TrigType.Delete) == PTrigger.TrigType.Delete)
                            throw new DBException("42146", "NEW", "DELETE").Mix();
                        if (tok == Qlx.TABLE)
                        {
                            Next();
                            if (nt != null)
                                throw new DBException("42143", "NEW").Mix();
                            nt = new Ident(lxr.val.ToString(), tabl.uid);
                            Mustbe(Qlx.Id);
                            continue;
                        }
                        if (Match(Qlx.ROW))
                            Next();
                        if (nr != null)
                            throw new DBException("42143", "NEW ROW").Mix();
                        if (tok == Qlx.AS)
                            Next();
                        nr = new Ident(lxr.val.ToString(), tabl.uid);
                        Mustbe(Qlx.Id);
                    }
                }
            }
            if (tok == Qlx.FOR)
            {
                Next();
                Mustbe(Qlx.EACH);
                if (Match(Qlx.ROW))
                {
                    Next();
                    tgtype |= PTrigger.TrigType.EachRow;
                }
                else
                {
                    Mustbe(Qlx.STATEMENT);
                    if (Match(Qlx.DEFERRED))
                    {
                        tgtype |= PTrigger.TrigType.Deferred;
                        Next();
                    }
                    tgtype |= PTrigger.TrigType.EachStatement;
                }
            }
            if (!tgtype.HasFlag(PTrigger.TrigType.EachRow))
            {
                if (nr != null || or != null)
                    throw new DBException("42148").Mix();
            }
            var st = lxr.start;
            var cols = CList<long>.Empty;
            for (var b = cls?.First(); b is not null; b = b.Next())
                if (cx.names[b.value().ident].Item2 is long xi && xi > 0)
                    cols += xi;
            var np = cx.db.nextPos;
            var pt = new PTrigger(trig.ident, tb.defpos, (int)tgtype, cols,
                    or, nr, ot, nt,
                    new Ident(new string(lxr.input, st, lxr.input.Length - st),st),
                    nst, cx, np);
            var ix = LexDp();
            ParseTriggerDefinition(pt);
            pt.src = new Ident(new string(lxr.input, st, lxr.pos - st), ix);
            cx.parse = op;
            pt.framing = new Framing(cx, nst);
            cx.Add(pt);
            cx.result = null;
            cx.binding = CTree<long, TypedValue>.Empty;
        }
        /// <summary>
        /// Event = 	INSERT | DELETE | (UPDATE [ OF id { ',' id } ] ) .
        /// </summary>
        /// <param name="type">ref: the trigger type</param>
		PTrigger.TrigType ParseTriggerHow(PTrigger.TrigType type)
        {
            if (tok == Qlx.INSERT)
            {
                Next();
                type |= PTrigger.TrigType.Insert;
            }
            else if (Match(Qlx.UPDATE))
            {
                Next();
                type |= PTrigger.TrigType.Update;
            }
            else
            {
                Mustbe(Qlx.DELETE);
                type |= PTrigger.TrigType.Delete;
            }
            return type;
        }
        /// <summary>
		/// Alter =		ALTER DOMAIN id AlterDomain { ',' AlterDomain } 
		/// |	ALTER FUNCTION id '(' Parameters ')' RETURNS Type Statement
		/// |	ALTER PROCEDURE id '(' Parameters ')' Statement
		/// |	ALTER Method Statement
        /// |   ALTER TABLE id TO id
		/// |	ALTER TABLE id AlterTable { ',' AlterTable } 
        /// |	ALTER TYPE id AlterType { ',' AlterType } 
        /// |   ALTER VIEW id AlterView { ',' AlterView } 
        /// </summary>
        /// <returns>A tree of Executable references</returns>
		void ParseAlter()
        {
            Next();
            MethodModes();
            Match(Qlx.CONSTRUCTOR, Qlx.DOMAIN, Qlx.FUNCTION, Qlx.GRAPH, Qlx.INSTANCE, Qlx.METHOD,
                Qlx.OVERRIDING, Qlx.PROCEDURE, Qlx.STATIC, Qlx.TABLE, Qlx.TYPE, Qlx.ROLE, Qlx.VIEW);
            switch (tok)
            {
                case Qlx.CONSTRUCTOR: ParseMethodDefinition(); break;
                case Qlx.DOMAIN: ParseAlterDomain(); break;
                case Qlx.FUNCTION: ParseAlterProcedure(); break;
                case Qlx.GRAPH: ParseAlterGraph(); break;
                case Qlx.INSTANCE: ParseMethodDefinition(); break;
                case Qlx.METHOD: ParseMethodDefinition(); break;
                case Qlx.OVERRIDING: ParseMethodDefinition(); break;
                case Qlx.PROCEDURE: ParseAlterProcedure(); break;
                case Qlx.STATIC: ParseMethodDefinition(); break;
                case Qlx.TABLE: ParseAlterTable(); break;
                case Qlx.TYPE: ParseAlterType(); break;
                case Qlx.VIEW: ParseAlterView(); break;
                default:
                    throw new DBException("42125", tok).Mix();
            }
        }

        private void ParseAlterGraph()
        {
            Next();
            var t = false;
            if (t=Match(Qlx.TYPE))
                Next();
            var id = lxr.val.ToString();
            Mustbe(Qlx.Id);
            var ob = cx.db.objects[cx.role.dbobjects[id]] as DBObject;
            var m = BTree<long, object>.Empty;
            if (ob!=null)
                m += (Executable.UseGraph,ob);
            var op = Mustbe(Qlx.ADD,Qlx.SET,Qlx.REMOVE);
            var s = StartStatement();
            var e = Executable.Empty;
            string? ni = null;
            if (Match(Qlx.Id))
            {
                ni = lxr.val.ToString();
                Next();
                s = StartStatement();
            }
            if (s)
                e = ParseStatement(m);
     /*       if (t && ob is TGraphType gt)
            {
                var ts = gt.elementTypes;
                var tl = CTree<string, long>.Empty;
                if (cx.db.objects[nb?.defpos ?? -1L] is Domain nt)
                    switch (op)
                    {
                        case Qlx.ADD: ts += (nt.defpos, true); break;
                        case Qlx.REMOVE: ts -= nt.defpos; break;
                    }
                else
                {
                    if (Match(Qlx.LBRACE))
                    {
                        tl = ParseNestedGraphTypeSpecification(tl);
                        if (op == Qlx.SET)
                            ts = CTree<long, bool>.Empty;
                        for (var b = tl.First(); b != null; b = b.Next())
                            switch (op)
                            {
                                case Qlx.SET:
                                case Qlx.ADD: ts += (b.value(), true); break;
                                case Qlx.REMOVE: ts -= b.value(); break;
                            }
                    }
                    else
                    {
                        var dp = ParseElementTypeSpec(tl);
                        if (cx.db.objects[dp] is Domain nd)
                            switch (op)
                            {
                                case Qlx.SET:
                                case Qlx.ADD: ts += (nd.defpos, true); break;
                                case Qlx.REMOVE: ts -= nd.defpos; break;
                            }
                    }
                }
                cx.Add(gt+ (GraphType.ElementTypes, ts));
                return;
            } */
            if (cx.graph==null) return;
            var nl = cx.graph.nodes;
            if (ni != null && cx.db.objects[cx.names[ni].Item2] is GqlNode gn && gn.Eval(cx) is TNode tn)
            {
                switch (op)
                {
                    case Qlx.SET:
                    case Qlx.ADD:
                        {
                            var ts = nl[tn.dataType] ?? CTree<long, bool>.Empty;
                            nl += (tn.dataType, ts+(tn.defpos,true)); break;
                        }
                    case Qlx.REMOVE:
                        {
                            if (nl[tn.dataType] is CTree<long, bool> ns)
                            {
                                ns -= tn.defpos;
                                if (ns.Count == 0)
                                    nl -= tn.dataType;
                                else
                                    nl += (tn.dataType, ns);
                            }
                            break;
                        }
                }
                cx.graph = new TGraph(nl, cx.graph.iri, cx.graph.scenarii);
            }
            else if (ParseStatement(m) is MatchStatement ms)
            {
                var pi = new Ident("_p", cx.GetUid());
                var gp = new TGParam(pi.uid, "_p", Domain.PathType, TGParam.Type.Path, ms.defpos);
                lxr.tgs += (pi.uid, gp);
                var qi = cx.Add(new QlValue(pi, new BList<Ident>(pi), cx, Domain.PathType));
                cx.Add(pi.ident, pi.lp, qi);
                cx.bindings += (pi.uid, qi.domain);
                if (ms._Obey(cx) is Context nc && nc.obs[ms.bindings] is ExplicitRowSet es
                    && qi is QlValue q)
                {
                    for (var b = es.First(nc); b != null; b = b.Next(nc))
                        if (q.Eval(cx) is TNode n)
                            switch (op)
                            {
                                case Qlx.SET:
                                case Qlx.ADD:
                                    {
                                        var ts = nl[n.dataType] ?? CTree<long, bool>.Empty;
                                        nl += (n.dataType, ts + (n.defpos, true)); break;
                                    }
                                case Qlx.REMOVE:
                                    {
                                        var ts = nl[n.dataType] ?? CTree<long, bool>.Empty;
                                        ts -= n.defpos;
                                        if (ts == CTree<long, bool>.Empty)
                                            nl -= n.dataType;
                                        else
                                            nl += (n.dataType, ts);
                                        break;
                                    }
                            }
                }
                cx.graph = new TGraph(nl, cx.graph.iri, cx.graph.scenarii);
            }
            if (cx.graph.iri!=null)
                cx.AddCatalog(cx.graph.iri,cx.graph);
        }

        /// <summary>
        /// id AlterTable { ',' AlterTable } 
        /// </summary>
        /// <returns>A tree of Executable references</returns>
        void ParseAlterTable()
        {
            Next();
            Table tb;
            var o = new Ident(this);
            Mustbe(Qlx.Id);
            tb = cx.GetObject(o.ident) as Table ??
                throw new DBException("42107", o).Mix();
            ParseAlterTableOps(tb);
        }
        /// <summary>
        /// AlterView = SET (INSERT|UPDATE|DELETE) SqlStatement
        ///     |   TO id
        ///     |   SET SOURCE To QueryExpression
        ///     |   [DROP]TableMetadata
        /// </summary>
        /// <returns>A tree of Executable references</returns>
        void ParseAlterView()
        {
            Next();
            var nm = new Ident(this);
            Mustbe(Qlx.Id);
            Domain vw = (Domain)(cx.GetObject(nm.ident) ??
                throw new DBException("42107", nm).Mix());
            ParseAlterOp(vw);
            while (tok == Qlx.COMMA)
            {
                Next();
                ParseAlterOp(vw);
            }
        }
        /// <summary>
        /// Parse an alter operation
        /// </summary>
        /// <param name="db">the database</param>
        /// <param name="ob">the object to be affected</param>
        /// <returns>A tree of Executable references</returns>
        void ParseAlterOp(Domain ob)
        {
            var tr = cx.db as Transaction ?? throw new DBException("2F003");
            var kind = (ob is View) ? Qlx.VIEW : Qlx.FUNCTION;
            var nst = cx.db.nextStmt;
            var op = cx.parse;
            cx.parse = ExecuteStatus.Compile;
            long np;
            if (tok == Qlx.SET && ob is View)
            {
                Next();
                int st;
                Ident s;
                var lp = LexDp();
                Mustbe(Qlx.SOURCE);
                Mustbe(Qlx.TO);
                st = lxr.start;
                var qe = ParseStatements(BTree<long,object>.Empty);
                if (qe is not NestedStatement ne || ne.stms.Count!=1)
                    throw new DBException("42000");
                s = new Ident(new string(lxr.input, st, lxr.start - st), lp);
                cx.Add(new Modify("Source",lp, new QueryStatement(lp, ob), s, cx.db.nextPos, cx));
                cx.obs -= ne.defpos;
            }
            else if (tok == Qlx.TO)
            {
                Next();
                var nm = lxr.val;
                Mustbe(Qlx.Id);
                cx.Add(new Change(ob.defpos, nm.ToString(), cx.db.nextPos, cx));
            }
            else if (Match(Qlx.ALTER))
            {
                Next();
                var ic = new Ident(this);
                var tb = ob;
                Mustbe(Qlx.Id);
                ob = (Domain)(cx.GetObject(ic.ident) ??
                    throw new DBException("42135", ic.ident));
                if (cx.role.Denied(cx, Grant.Privilege.Metadata))
                    throw new DBException("42105").Add(Qlx.METADATA).Mix();
                var m = BTree<long, object>.Empty + (TableColumn._Table, tb.defpos) +
                     (DBObject.Defpos, cx.db.nextPos);
                var (s,tm) = ParseMetadata(Qlx.COLUMN,m);
                cx.Add(new PMetadata(ic.ident, 0, ob, s, tm, nst, cx.db.nextPos, cx));
            }
            if (StartMetadata(kind) || Match(Qlx.ADD))
            {
                if (cx.role.Denied(cx, Grant.Privilege.Metadata))
                    throw new DBException("42105").Add(Qlx.METADATA).Mix();
                if (Match(Qlx.ALTER))
                    Next();
                var (s,tm) = ParseMetadata(kind,BTree<long,object>.Empty);
                np = tr.nextPos;
                cx.Add(new PMetadata(ob.NameFor(cx), -1, ob, s, tm, nst, np, cx));
            }
                cx.parse = op;
        }
        /// <summary>
        /// id AlterDomain { ',' AlterDomain } 
        /// </summary>
        /// <returns>A tree of Executable references</returns>
        CList<long> ParseAlterDomain()
        {
            Next();
            var c = ParseIdent();
            var es = CList<long>.Empty;
            if (cx.GetObject(c.ident) is not Domain d)
                throw new DBException("42161", "domain id");
            es += ParseAlterDomainOp(d);
            while (tok == Qlx.COMMA)
            {
                Next();
                es += ParseAlterDomainOp(d);
            }
            return es;
        }
        /// <summary>
        /// AlterDomain =  SET DEFAULT TypedValue 
        /// |	DROP DEFAULT
        /// |	TYPE Type
        /// |	AlterCheck .
        /// AlterCheck =	ADD CheckConstraint 
        /// |	DROP CONSTRAINT id .
        /// </summary>
        /// <param name="db">the database</param>
        /// <param name="d">the domain object</param>
        /// <returns>A tree of Executable references</returns>
        CList<long> ParseAlterDomainOp(Domain d)
        {
            var es = CList<long>.Empty;
            var tr = cx.db as Transaction ?? throw new DBException("2F003");
            if (tok == Qlx.SET)
            {
                Next();
                Mustbe(Qlx.DEFAULT);
                int st = lxr.start;
                var dv = ParseSqlValue(new BTree<long,object>(DBObject._Domain,Domain.For(d.kind)));
                string ds = new(lxr.input, st, lxr.start - st);
                if (cx.Add(new Edit(d, d.name, d + (Domain.Default, dv) + (Domain.DefaultString, ds),
                    cx.db.nextPos, cx)) is DBObject ef)
                    es += ef.defpos;
            }
            else if (Match(Qlx.ADD))
            {
                Next();
                Ident id;
                if (Match(Qlx.CONSTRAINT))
                {
                    Next();
                    id = new Ident(this);
                    Mustbe(Qlx.Id);
                }
                else
                    id = new Ident(this);
                Mustbe(Qlx.CHECK);
                Mustbe(Qlx.LPAREN);
                var nst = cx.db.nextStmt;
                int st = lxr.pos;
                var sc = ParseSqlValue(new BTree<long,object>(DBObject._Domain, Domain.Bool));
                string source = new(lxr.input, st, lxr.pos - st - 1);
                Mustbe(Qlx.RPAREN);
                if (cx.Add(new PCheck(d, id.ident, sc, source, nst, tr.nextPos, cx)) is DBObject co)
                    es += co.defpos;
            }
            else if (tok == Qlx.DROP)
            {
                Next();
                var dp = cx.db.Find(d)?.defpos ?? -1L;
                if (Match(Qlx.DEFAULT))
                {
                    Next();
                    if (cx.Add(new Edit(d, d.name, d, tr.nextPos, cx)) is DBObject ee)
                        es += ee.defpos;
                }
                else if (StartMetadata(Qlx.DOMAIN) || Match(Qlx.ADD, Qlx.DROP))
                {
                    if (tr.role.Denied(cx, Grant.Privilege.Metadata))
                        throw new DBException("42105").Add(Qlx.METADATA).Mix();
                    var (s,m) = ParseMetadata(Qlx.DOMAIN,BTree<long,object>.Empty);
                    if (cx.Add(new PMetadata(d.name, -1, d, s, m, cx.db.nextStmt, dp, cx)) is DBObject me)
                        es += me.defpos;
                }
                else
                {
                    Mustbe(Qlx.CONSTRAINT);
                    var n = new Ident(this);
                    Mustbe(Qlx.Id);
                    Drop.DropAction s = ParseDropAction();
                    var ch = (Check?)cx.GetObject(n.ident) ?? throw new DBException("42135", n.ident);
                    if (cx.Add(new Drop1(ch.defpos, s, tr.nextPos, tr)) is DBObject ed)
                        es += ed.defpos;
                }
            }
            else if (StartMetadata(Qlx.DOMAIN) || Match(Qlx.ADD, Qlx.DROP))
            {
                var nst = cx.db.nextStmt;
                var op = cx.parse;
                cx.parse = ExecuteStatus.Compile;
                if (cx.role.Denied(cx, Grant.Privilege.Metadata))
                    throw new DBException("42105").Add(Qlx.METADATA).Mix();
                var (s, m) = ParseMetadata(Qlx.DOMAIN,BTree<long,object>.Empty);
                if (cx.Add(new PMetadata(d.name, -1, d, s, m, nst, tr.nextPos, cx)) is DBObject eo)
                    es += eo.defpos;
                cx.parse = op;
            }
            else
            {
                Mustbe(Qlx.TYPE);
                var dt = ParseDataType();
                if (cx.Add(new Edit(d, d.name, dt, tr.nextPos, cx)) is DBObject ee)
                    es += ee.defpos;
            }
            return es;
        }
        /// <summary>
        /// DropAction = | RESTRICT | CASCADE .
        /// </summary>
        /// <returns>RESTRICT (default) or CASCADE</returns>
		Drop.DropAction ParseDropAction()
        {
            Match(Qlx.RESTRICT, Qlx.CASCADE);
            Drop.DropAction r = Drop.DropAction.Restrict;
            switch (tok)
            {
                case Qlx.CASCADE: r = Drop.DropAction.Cascade; Next(); break;
                case Qlx.RESTRICT: r = Drop.DropAction.Restrict; Next(); break;
            }
            return r;
        }
        /// <summary>
        /// |   ALTER TABLE id AlterTable { ',' AlterTable }
        /// </summary>
        /// <param name="tb">the database</param>
        /// <param name="tb">the tble</param>
        /// <returns>A tree of Executable references</returns>
        void ParseAlterTableOps(Table tb)
        {
            cx.AddDefs(LexLp(),tb);
            ParseAlterTable(tb);
            while (tok == Qlx.COMMA)
            {
                Next();
                ParseAlterTable(tb);
            }
        }
        /// <summary>
        /// AlterTable =   TO id
        /// |   Enforcement
        /// |   ADD ColumnDefinition
        ///	|	ALTER [COLUMN] id AlterColumn { ',' AlterColumn }
        /// |	DROP [COLUMN] id DropAction
        /// |	(ADD|DROP) (TableConstraintDef |VersioningClause)
        /// |   SET TableConstraintDef ReferentialAction
        /// |   ADD TablePeriodDefinition [ AddPeriodColumnList ]
        /// |   ALTER PERIOD id To id
        /// |   DROP TablePeriodDefinition
        /// |   [DROP] Metadata
        /// |	AlterCheck .
        /// </summary>
        /// <param name="db">the database</param>
        /// <param name="tb">the Table object</param>
        /// <returns>A tree of Executable references</returns>
        void ParseAlterTable(Table tb)
        {
            var tr = cx.db as Transaction ?? throw new DBException("2F003");
            cx.Add(tb.framing);
            if (Match(Qlx.TO))
            {
                Next();
                var o = lxr.val;
                Mustbe(Qlx.Id);
                cx.Add(new Change(tb.defpos, o.ToString(), tr.nextPos, cx));
                return;
            }
            Match(Qlx.ADD,Qlx.DROP,Qlx.ALTER);
            var drop = false;
            if (Match(Qlx.DROP))
            {
                drop = true;
                Next();
                if (Match(Qlx.COLUMN))
                    Next();
            }
            if (Match(Qlx.LEVEL))
                ParseClassification(tb);
            if (Match(Qlx.SCOPE))
                ParseEnforcement(tb);
            var md = tb.infos[tb.definer]?.metadata??TMetadata.Empty;
            var ms = "";
            if (StartMetadata(Qlx.TABLE))
            {
                var m = BTree<long, object>.Empty + (TableColumn._Table, tb.defpos) + (DBObject.Gql, GQL.DropStatement);
                var (x, y) = ParseMetadata(Qlx.TABLE, m);
                ms += x; md += y;
            }
            if (Match(Qlx.ADD))
            {
                var nst = cx.db.nextStmt;
                var op = cx.parse;
                cx.parse = ExecuteStatus.Compile;
                Next();
                if (StartMetadata(Qlx.TABLE))
                {
                    var (x, y) = ParseMetadata(Qlx.TABLE, new BTree<long, object>(TableColumn._Table, tb.defpos));
                    ms += x; md += y;
                    cx.Add(new PMetadata(tb.NameFor(cx), 0, tb, ms, md, nst, cx.db.nextPos, cx));
                    cx.parse = op;
                    return;
                }
                else
                {
                    if (Match(Qlx.COLUMN))
                        Next();
                    (ms, md, tb) = ParseColumnDefin(tb, ms, md);
                    return;
                }
            }
            else if (Match(Qlx.ALTER))
            {
                Next();
                if (Match(Qlx.COLUMN))
                    Next();
                var o = new Ident(this);
                Mustbe(Qlx.Id);
                var col = (TableColumn?)cx._Ob(tb.ColFor(cx, o.ident))
                        ?? throw new DBException("42112", o.ident);
                while (StartMetadata(Qlx.COLUMN) || Match(Qlx.TO, Qlx.REF, Qlx.SET, Qlx.DROP, Qlx.ADD, Qlx.TYPE))
                    tb = ParseAlterColumn(tb, col, o.ident);
                return;
            }
            else if (Match(Qlx.SET))
            {
                Next();
                ConstraintDefinition(tb, null, false);
            }
            else if (Match(Qlx.Id)) // alter table xx drop column
            {
                var name = new Ident(this);
                Next();
                Drop.DropAction act = ParseDropAction();
                var tc = (TableColumn?)tr.objects[tb.ColFor(cx, name.ident)]
                   ?? throw new DBException("42135", name);
                if (tc != null)
                    cx.Add(new Drop1(tc.defpos, act, tr.nextPos, tr));
                return;
            }
            else if (md != TMetadata.Empty)
            {
                var dropaction = //{ Restrict=0,Null=1,Default=2,Cascade=3}
                                    md.Contains(Qlx.RESTRICT) ? Drop.DropAction.Restrict
                                    : md.Contains(Qlx.NULL) ? Drop.DropAction.Null
                                    : md.Contains(Qlx.DEFAULT) ? Drop.DropAction.Default
                                    : md.Contains(Qlx.CASCADE) ? Drop.DropAction.Cascade
                                    : Drop.DropAction.Restrict;
                for (var b = md.First(); b != null; b = b.Next())
                    switch (b.key())
                    {
                        case Qlx.CHECK:
                        case Qlx.CONSTRAINT:
                            if (cx.GetObject(b.value().ToString()) is Check ck)
                                cx.Add(new Drop1(ck.defpos, dropaction, cx.db.nextPos, cx.db));
                            return;
                        case Qlx.PRIMARY:
                        case Qlx.FOREIGN:
                        case Qlx.UNIQUE:
                            {
                                var cl = BList<DBObject>.Empty;
                                for (var c = (b.value() as TList)?.First(); c != null; c = c.Next())
                                    cl += cx._Ob(c.Value().ToLong() ?? -1L) as DBObject
                                        ?? throw new PEException("PE31402");
                                var dm = new Domain(Qlx.ROW, cx, cl);
                                if (tb.FindIndex(cx.db, dm.rowType)?[0] is Level3.Index x)
                                    if (b.key() == Qlx.PRIMARY)
                                        cx.Add(new Drop1(x.defpos, dropaction, cx.db.nextPos, cx.db));
                                    else
                                        cx.Add(new Drop(x.defpos, cx.db.nextPos, cx.db));
                                return;
                            }
                    }
            }
            else if (drop)
                cx.Add(new Drop(tb.defpos, cx.db.nextPos, cx.db));
            else
                cx.Add(new PMetadata(tb.NameFor(cx), 0, tb, ms, md, cx.db.nextStmt, cx.db.nextPos, cx));
        }
        /// <summary>
        /// <summary>
        /// AlterColumn = 	TO id
        /// |   SET DEFAULT QlValue
        /// |   REF int
        /// |	(SET|DROP) ColumnConstraint 
        /// |	AlterDomain
        /// |	SET GenerationRule.
        /// </summary>
        /// <param name="db">the database</param>
        /// <param name="tb">the tble object</param>
        /// <param name="tc">the tble column object</param>
        Table ParseAlterColumn(Table tb, TableColumn tc, string nm)
        {
            var tr = cx.db as Transaction ?? throw new DBException("2F003");
            var nst = cx.db.nextStmt;
            var op = cx.parse;
            cx.parse = ExecuteStatus.Compile;
            var m = BTree<long, object>.Empty + (TableColumn._Table, tb.defpos)
                + (DBObject._Domain,tc.domain) + (ObInfo.Name, nm);
            TypedValue o;
            if (Match(Qlx.TO))
            {
                Next();
                var n = new Ident(this);
                Mustbe(Qlx.Id);
                var pc = new Change(tc.defpos, n.ident, tr.nextPos, cx);
                tb = (Table)(cx.Add(pc) ?? throw new DBException("42105").Add(Qlx.ALTER));
                return tb;
            }
            else if (Match(Qlx.REF))
            {
                Next();
                o = lxr.val;
                Mustbe(Qlx.INTEGERLITERAL);
                if (o.ToInt() is not int n)
                    throw new DBException("42161", "INTEGER");
                var pa = new Alter3(tc.defpos, nm, n, tb, tc.domain,
                   "", tc.optional, tc.generation, nst, tr.nextPos, cx);
                tb = (Table)(cx.Add(pa) ?? throw new DBException("42105").Add(Qlx.REF));
                return tb;
            }
            else if (Match(Qlx.ADD,Qlx.SET))
            {
                Next();
                if (Match(Qlx.DEFAULT))
                {
                    Next();
                    int dd = lxr.start;
                    var g = Generation.Default;
                    var gs = lxr.start;
                    var oc = cx.parse;
                    var tm = TMetadata.Empty;
                    cx.parse = ExecuteStatus.Compile;
                        for (var b = tb.rowType.First(); b != null; b = b.Next())
                            if (b.value() is long p && cx.db.objects[p] is TableColumn c)
                            {
                                var n = c.NameFor(cx) ?? "";
                                var rv = new QlInstance(0L, cx.GetUid(), cx, nm, -1L, c.defpos);
                                cx.Add(rv);
                                cx.Add(nm, 0L, rv);
                            }
                    var st = lxr.start;
                    var sv = (QlValue)cx.Add(ParseSqlValue(m + (DBObject._Domain, tc.domain)));
           //         if (Match(Qlx.RPAREN))
           //             Next();
                    cx.Add(sv);
                    tm += (Qlx.VALUE, new TInt(sv.defpos));
                    tm += (Qlx.DEFAULT, new TChar(new string(lxr.input, dd, lxr.pos - dd)));
                    tm += (Qlx.GENERATED, new TInt((int)g));
                    cx.parse = oc;
                    var s = new string(lxr.input, st-1, lxr.pos - st+1);
                    tc = (TableColumn)(cx.Add(new PMetadata(nm, 0, tc, "default " + s, tm,nst,cx.db.nextPos,cx))
                        ??throw new DBException("42105"));
                }
                else
                {
                    var (ms, md) = ParseMetadata(Qlx.COLUMN, m + (DBObject.Defpos, tc.defpos));
                    if (tb.Denied(cx, Grant.Privilege.Metadata))
                        throw new DBException("42105").Add(Qlx.METADATA).Mix();
                    var pm = new PMetadata(nm, 0, tc, ms, md, nst, tr.nextPos, cx);
                    tc = (TableColumn)(cx.Add(pm) ?? throw new DBException("42105").Add(Qlx.METADATA));
                }
 //               tc += (DBObject._Framing, tc.framing + new Framing(cx, nst));
                cx.Add(tc);
                cx.db += tc;
                cx.parse = op;
            }
            else if (tok == Qlx.DROP)
            {
                Next();
                if (StartMetadata(Qlx.COLUMN))
                {
                    if (tb.Denied(cx, Grant.Privilege.Metadata))
                        throw new DBException("42105").Add(Qlx.METADATA, new TChar(tc.NameFor(cx))).Mix();
                    var (s, tm) = ParseMetadata(Qlx.COLUMN, m+ (DBObject.Defpos, tc.defpos));
                    tm += (Qlx.DROP, TBool.True);
                    var pm = new PMetadata(nm, 0, tc, s, tm, nst, tr.nextPos, cx);
                    tc = (TableColumn)(cx.Add(pm) ?? throw new DBException("42105").Add(Qlx.COLUMN));
                }
            }
            return (Table)(cx._Ob(tb.defpos) ??tb);
        }
        /// <summary>
		/// AlterType = TO id
        ///     |   ADD ( Member | Method )
		/// 	|	SET Member_id To id
        /// 	|   SET UNDER id
		/// 	|	DROP ( Member_id | (MethodType Method_id '('Type{','Type}')')) DropAction
        /// 	|   DROP UNDER id
		/// 	|	ALTER Member_id AlterMember { ',' AlterMember } .
        /// </summary>
        void ParseAlterType()
        {
            var tr = cx.db as Transaction ?? throw new DBException("2F003");
            var nst = cx.db.nextStmt;
            var op = cx.parse;
            cx.parse = ExecuteStatus.Compile;
            Next();
            var id = new Ident(this);
            Mustbe(Qlx.Id);
            if (cx.role is not Role ro || (!ro.dbobjects.Contains(id.ident)) ||
            cx._Ob(ro.dbobjects[id.ident]) is not UDType tp || tp.infos[ro.defpos] is not ObInfo oi)
                throw new DBException("42133", id.ident).Mix()
                    .Add(Qlx.TYPE, new TChar(id.ident));
            if (tok == Qlx.TO)
            {
                Next();
                var ni = new Ident(this);
                Mustbe(Qlx.Id);
                cx.Add(new Change(ro.dbobjects[id.ident], ni.ident, tr.nextPos, cx));
            }
            else if (tok == Qlx.SET)
            {
                Next();
                if (Match(Qlx.UNDER))
                {
                    Next();
                    var ui = new Ident(this);
                    Mustbe(Qlx.Id);
                    if (cx.role.dbobjects.Contains(ui.ident)
                        && cx._Ob(cx.role.dbobjects[ui.ident]) is UDType tu)
                        cx.Add(new EditType(id.ident, tp, tp, new CTree<Domain, bool>(tu, true), cx.db.nextPos, cx));
                    else
                        throw new DBException("42107", ui.ident);
                }
                else
                {
                    id = new Ident(this);
                    Mustbe(Qlx.Id);
                    var sq = tp.PosFor(cx, id.ident);
                    var ts = tp.ColFor(cx, id.ident);
                    if (cx._Ob(ts) is not TableColumn tc)
                        throw new DBException("42133", id).Mix()
                            .Add(Qlx.TYPE, new TChar(id.ident));
                    Mustbe(Qlx.TO);
                    var ni = new Ident(this);
                    Mustbe(Qlx.Id);
                    new Alter3(tc.defpos, ni.ident, tc.seq, tp, tc.domain,
                        "", tc.optional, tc.generation, nst, tr.nextPos, cx);
                }
            }
            else if (tok == Qlx.DROP)
            {
                Next();
                if (Match(Qlx.CONSTRAINT, Qlx.COLUMN))
                {
                    ParseDropStatement();
                    return;
                }
                if (Match(Qlx.UNDER))
                {
                    Next();
                    var st = tp.super?.First()?.key() as UDType ?? throw new PEException("PE92612");
                    cx.Add(new EditType(id.ident, tp, st, CTree<Domain, bool>.Empty, cx.db.nextPos, cx));
                }
                else
                {
                    id = new Ident(this);
                    if (MethodModes())
                    {
                        MethodName mn = ParseMethod(Domain.Null);
                        if (mn.name is not Ident nm
                            || cx._Ob(oi?.methodInfos?[nm.ident]?[Database.Signature(mn.ins)] ?? -1L) is not Method mt)
                            throw new DBException("42133", tp).Mix().
                                Add(Qlx.TYPE, new TChar(tp.name));
                        ParseDropAction();
                        new Drop(mt.defpos, tr.nextPos, tr);
                    }
                    else
                    {
                        if (cx._Ob(tp.ColFor(cx, id.ident)) is not TableColumn tc)
                            throw new DBException("42133", id).Mix()
                                .Add(Qlx.TYPE, new TChar(id.ident));
                        ParseDropAction();
                        new Drop(tc.defpos, tr.nextPos, tr);
                    }
                }
            }
            else if (Match(Qlx.ADD))
            {
                Next();
                if (Match(Qlx.CONSTRAINT))
                {
                    cx.AddDefs(LexLp(), tp);
                    ParseCheckConstraint(tp);
                    return;
                }
                if (Match(Qlx.COLUMN))
                {
                    var (ms, md, tb) = ParseColumnDefin(tp, "", TMetadata.Empty);
                    return;
                }
                MethodModes();
                if (Match(Qlx.INSTANCE, Qlx.STATIC, Qlx.CONSTRUCTOR, Qlx.OVERRIDING, Qlx.METHOD))
                {
                    ParseMethodHeader(tp);
                    return;
                }
                if (StartMetadata(Qlx.TYPE))
                    ParseTypeMetadata(id, tp, BTree<long, object>.Empty);
                else
                {
                    var m = BTree<long, object>.Empty + (Domain.Kind, tp.kind)
                        + (TableColumn._Table, tp.defpos);
                    var (nm, dm, s, md) = ParseMember(m);
                    var c = new PColumn2(tp, nm.ident, dm, "",
                        md[Qlx.OPTIONAL]?.ToBool() ?? true, Generation.No, tr.nextStmt, tr.nextPos, cx);
                    cx.Add(c);
                    var tc = (TableColumn)(cx.obs[c.defpos] ?? throw new DBException("42105").Add(Qlx.COLUMN));
                    if (md != TMetadata.Empty)
                        cx.Add(new PMetadata(nm.ident, 0, tc, s, md, nst, tr.nextPos, cx));
                }
            }
            else if (Match(Qlx.ALTER))
            {
                Next();
                id = new Ident(this);
                Mustbe(Qlx.Id);
                if (cx._Ob(tp.ColFor(cx, id.ident)) is not TableColumn tc)
                    throw new DBException("42133", id).Mix()
                        .Add(Qlx.TYPE, new TChar(id.ident));
                ParseAlterMembers(tc);
            }
            else if (StartMetadata(Qlx.TYPE))
                ParseTypeMetadata(id, tp, BTree<long, object>.Empty);
            cx.parse = op;
        }
        /// <summary>
        /// AlterMember =	TYPE Type
        /// 	|	SET DEFAULT TypedValue
        /// 	|	DROP DEFAULT .
        /// </summary>
        /// <param name="db">the database</param>
        /// <param name="tc">The UDType member</param>
        TableColumn ParseAlterMembers(TableColumn tc)
        {
            if (tc.infos[cx.role.defpos] is not ObInfo ci)
                throw new DBException("42105").Add(Qlx.COLUMN);
            var tr = cx.db as Transaction ?? throw new DBException("2F003");
            var nst = cx.db.nextStmt;
            TypedValue dv = tc.domain.defaultValue;
            var ds = "";
            for (; ; )
            {
                if (tok == Qlx.TO)
                {
                    Next();
                    var n = new Ident(this);
                    Mustbe(Qlx.Id);
                    tc = (TableColumn)(cx.Add(new Change(tc.defpos, n.ident, tr.nextPos, cx))
                        ?? throw new DBException("42105").Add(Qlx.NAME));
                    goto skip;
                }
                else if (Match(Qlx.TYPE))
                {
                    Next();
                    tc = (TableColumn)tc.New(tc.mem + ParseDataType().mem);
                }
                else if (tok == Qlx.SET)
                {
                    Next();
                    Mustbe(Qlx.DEFAULT);
                    var st = lxr.start;
                    dv = lxr.val;
                    Next();
                    ds = new string(lxr.input, st, lxr.start - st);
                    tc += (Domain.DefaultString, ds);
                    tc += (Domain.Default, dv);
                }
                else if (tok == Qlx.DROP)
                {
                    Next();
                    Mustbe(Qlx.DEFAULT);
                    dv = TNull.Value;
                    tc += (Domain.Default, dv);
                }
                if (cx._Ob(tc.tabledefpos) is Domain td && ci.name is not null)
                    tc = (TableColumn)(cx.Add(new Alter3(tc.defpos, ci.name, td.PosFor(cx, ci.name),
                         (Table?)cx._Ob(tc.tabledefpos) ?? throw new DBException("42105").Add(Qlx.DOMAIN),
                         tc.domain, "", tc.optional,tc.generation, nst,
                         tr.nextPos, cx)) ?? throw new DBException("42105"));
                skip:
                if (tok != Qlx.COMMA)
                    break;
                Next();
            }
            return tc;
        }
        /// <summary>
        /// FUNCTION id '(' Parameters ')' RETURNS Type Statement
        /// PROCEDURE id '(' Parameters ')' Statement
        /// </summary>
        /// <returns>the executable</returns>
		void ParseAlterProcedure()
        {
            bool func = Match(Qlx.FUNCTION);
            Next();
            ParseProcedureClause(func, Qlx.ALTER);
        }
        /// <summary>
		/// DropStatement = 	DROP DropObject DropAction .
		/// DropObject = 	ORDERING FOR id
		/// 	|	ROLE id
		/// 	|	TRIGGER id
		/// 	|	ObjectName .
        /// </summary>
        /// <returns>the executable</returns>
		void ParseDropStatement()
        {
            var tr = cx.db as Transaction ?? throw new DBException("2F003");
            Next();
            if (Match(Qlx.ORDERING))
            {
                Next(); Mustbe(Qlx.FOR);
                var o = new Ident(this);
                Mustbe(Qlx.Id);
                ParseDropAction(); // ignore if present
                var tp = cx._Ob(cx.role.dbobjects[o.ident]) as Domain ??
                    throw new DBException("42133", o.ToString()).Mix();
                cx.Add(new Ordering(tp, -1L, OrderCategory.None, tr.nextPos, cx));
            }
            else
            {
                var (ob, _) = ParseObjectName();
                var a = ParseDropAction();
                ob.Cascade(cx, a);
            }
        }
        bool StartStdFunctionRefs()
        {
            return Match(Qlx.COLLECT, Qlx.CURRENT, Qlx.DESCRIBE, Qlx.ELEMENT, Qlx.ELEMENTID, Qlx.EVERY,
    Qlx.EXTRACT, Qlx.FIRST_VALUE, Qlx.FUSION, Qlx.GROUPING, Qlx.HTTP, Qlx.JSON,
    Qlx.LABELS, Qlx.LAST_VALUE, Qlx.LAST_DATA, Qlx.PARTITION, Qlx.UNNEST,
    Qlx.CHAR_LENGTH, Qlx.WITHIN, Qlx.REF, Qlx.ROW_NUMBER, Qlx.SOME, 
    Qlx.SPECIFICTYPE, Qlx.SUBSTRING, Qlx.COLLECT, Qlx.INTERSECTION, Qlx.ROWS,

#if OLAP
                Sqlx.CORR, Sqlx.COVAR_POP, Sqlx.COVAR_SAMP, Sqlx.CUME_DIST, Sqlx.DENSE_RANK,
                Sqlx.PERCENT_RANK, Sqlx.PERCENTILE_CONT, Sqlx.PERCENTILE_DISC,
                Sqlx.POSITION_REGEX, Sqlx.RANK, Sqlx.REGR_COUNT, Sqlx.REGR_AVGX, Sqlx.REGR_AVGY,
                Sqlx.REGR_INTERCEPT, Sqlx.REGR_R2, Sqlx.REGR_SLOPE, Sqlx.REGR_SXX, Sqlx.REGR_SXY,
                Sqlx.REGR_SYY, Sqlx.VAR_POP, Sqlx.VAR_SAMP,
#endif
#if SIMILAR
                Sqlx.OCCURRENCES_REGEX, Sqlx.SUBSTRING_REGEX, Sqlx.TRANSLATE_REGEX,
#endif
    Qlx.VERSIONING);
        }
        bool StartDataType()
        {
            return tok switch
            {
                Qlx.CHARACTER or Qlx.CHAR or Qlx.VARCHAR or Qlx.NATIONAL or Qlx.NCHAR or Qlx.STRING 
                or Qlx.BOOLEAN or Qlx.NUMERIC or Qlx.DECIMAL or Qlx.DEC or Qlx.FLOAT or Qlx.REAL 
                or Qlx.DOUBLE or Qlx.INT or Qlx.INTEGER or Qlx.BIGINT or Qlx.SMALLINT
                or Qlx.FLOAT16 or Qlx.FLOAT32 or Qlx.FLOAT64 or Qlx.FLOAT128 or Qlx.FLOAT256 
                or Qlx.INT8 or Qlx.INT16 or Qlx.INT32 or Qlx.INT64 or Qlx.INTEGER128 or Qlx.INT256 
                or Qlx.SIGNED or Qlx.UNSIGNED or Qlx.BINARY or Qlx.BLOB or Qlx.NCLOB or Qlx.UINT 
                or Qlx.UINT8 or Qlx.UINT16 or Qlx.UINT32 or Qlx.UINT64 or Qlx.UINT128 or Qlx.UINT256 
                or Qlx.CLOB or Qlx.DATE or Qlx.TIME or Qlx.TIMESTAMP or Qlx.INTERVAL or Qlx.DOCUMENT 
                or Qlx.DOCARRAY or Qlx.CHECK or Qlx.ROW or Qlx.TABLE or Qlx.REF 
                or Qlx.DOCUMENT or Qlx.REF => true,
                _ => false,
            };
            ;
        }
        /// <summary>
		/// Type = 		StandardType | DefinedType | DomainName | REF(TableReference) .
		/// DefinedType = 	ROW  Representation
		/// 	|	TABLE Representation
        /// 	|   ( Type {, Type }) 
        ///     |   Type UNION Type { UNION Type }.
        /// </summary>
        /// <param name="pn">Parent Id (Type, or Procedure)</param>
		Domain ParseDataType(Ident? pn = null)
        {
            StartDataType();
            Domain? r = null;
            var br = false;
            if (Match(Qlx.TABLE, Qlx.ROW, Qlx.TYPE, Qlx.LPAREN))// anonymous row type
            {
                Qlx tp = tok;
                if (Match(Qlx.TABLE, Qlx.ROW, Qlx.TYPE))
                    Next();
                else
                    tp = Qlx.TYPE;
                var m = new BTree<long,object>(Domain.Kind, tp);
                if (pn!=null)
                    m += (DBObject._Ident, pn);
                if (tok == Qlx.LPAREN)
                    r = ParseRowTypeSpec(m); 
            }
            else
            {
                if (br = Match(Qlx.REF,Qlx.REFERENCES))
                    Next();
                var cn = new Ident(this);
                if (tok == Qlx.Id && cx.GetObject(cn.ident) is Table ut)
                {
                    Next();
                    r = ut;
                } 
                else
                    r = ParseStandardDataType();
                if (br)
                    r = new Domain(-1L, Qlx.REF, r);
            }
            if (r != null && Match(Qlx.ARRAY, Qlx.SET, Qlx.MULTISET, Qlx.LIST))
            {
                r = new Domain(-1L, tok, r);
                Next();
            }
            if (r == null || r.kind == Qlx.Null || r.kind == Qlx.CONTENT)
            {
                var o = new Ident(this);
                Next();
                r = (Domain)(cx._Ob(cx.role.dbobjects[o.ident]) ?? Domain.Content);
            }
            if (Match(Qlx.SENSITIVE))
            {
                r = (Domain)cx.Add(new Domain(cx.GetUid(), tok, r));
                Next();
            }
            return r;
        }
        /// <summary>
        /// StandardType = 	BooleanType | CharacterType | FloatType | IntegerType | LobType | NumericType | DateTimeType | IntervalType | XMLType .
        /// BooleanType = 	BOOLEAN .
        /// CharacterType = (([NATIONAL] CHARACTER) | CHAR | NCHAR | VARCHAR) [VARYING] ['('int ')'] [CHARACTER SET id ] Collate .
        /// Collate 	=	[ COLLATE id ] .
        /// There is no need to specify COLLATE UNICODE, since this is the default collation. COLLATE UCS_BASIC is supported but deprecated. Show the tree of available collations, see .NET documentation.
        /// FloatType =	(FLOAT|REAL) ['('int','int')'] .
        /// IntegerType = 	INT | INTEGER .
        /// LobType = 	BLOB | CLOB | NCLOB .
        /// CLOB is a synonym for CHAR in Pyrrho (both represent unbounded string). Similarly NCLOB is a synonym for NCHAR.
        /// NumericType = 	(NUMERIC|DECIMAL|DEC) ['('int','int')'] .
        /// DateTimeType =  (DATE | TIME | TIMESTAMP) ([IntervalField [ TO IntervalField ]] | ['(' int ')']).
        /// The use of IntervalFields when declaring DateTimeType  is an addition to the SQL standard.
        /// XMLType =	XML .
        /// </summary>
        /// <returns>the type</returns>
        Domain ParseStandardDataType()
        {
            Domain r = Domain.Null;
            Domain r0 = Domain.Null;
            var sg = Match(Qlx.SIGNED);
            var us = Match(Qlx.UNSIGNED);
            if (sg || us)
                Next();
            if (Match(Qlx.CHARACTER, Qlx.CHAR, Qlx.VARCHAR, Qlx.STRING, Qlx.CLOB, Qlx.NCLOB))
            {
                r = r0 = Domain.Char;
                Next();
                if (Match(Qlx.LARGE))
                {
                    Next();
                    Mustbe(Qlx.OBJECT); // CLOB is CHAR in Pyrrho
                }
                else if (Match(Qlx.VARYING))
                    Next();
                r = ParsePrecPart(r);
                if (Match(Qlx.CHARACTER))
                {
                    Next();
                    Mustbe(Qlx.SET);
                    var o = new Ident(this);
                    Mustbe(Qlx.Id);
                    r += (Domain.Charset, (Common.CharSet)Enum.Parse(typeof(Common.CharSet), o.ident, false));
                }
                if (Match(Qlx.COLLATE))
                    r += (Domain.Culture, new CultureInfo(ParseCollate()));
            }
            else if (Match(Qlx.NATIONAL, Qlx.NCHAR))
            {
                if (Match(Qlx.NATIONAL))
                {
                    Next();
                    Mustbe(Qlx.CHARACTER);
                }
                else
                    Next();
                r = r0 = Domain.Char;
                if (Match(Qlx.LARGE))
                {
                    Next();
                    Mustbe(Qlx.OBJECT); // NCLOB is NCHAR in Pyrrho
                }
                r = ParsePrecPart(r);
            }
            else if (Match(Qlx.NUMERIC, Qlx.DECIMAL, Qlx.DEC, Qlx.FLOAT, Qlx.FLOAT16, Qlx.FLOAT32, 
                Qlx.FLOAT64, Qlx.FLOAT128, Qlx.FLOAT256, Qlx.REAL, Qlx.DOUBLE))
            {
                r = r0 = Domain.Real;
                if (tok == Qlx.DOUBLE)
                    Mustbe(Qlx.PRECISION);
                Next();
                r = ParsePrecScale(r);
            }
            else if (Match(Qlx.INT, Qlx.INT8, Qlx.INT16, Qlx.INT32, Qlx.INT64, Qlx.INT128, Qlx.INT256,
                Qlx.INTEGER,Qlx.INTEGER8, Qlx.INTEGER16, Qlx.INTEGER32, Qlx.INTEGER64, Qlx.INTEGER128, 
                Qlx.INTEGER256, Qlx.BIGINT, Qlx.SMALLINT))
            {
                r = r0 = Domain.Int;
                Next();
                r = ParsePrecPart(r);
            }
            else if (Match(Qlx.BINARY))
            {
                Next();
                Mustbe(Qlx.LARGE);
                Mustbe(Qlx.OBJECT);
                r = r0 = Domain.Blob;
            }
            else if (Match(Qlx.BOOLEAN))
            {
                r = r0 = Domain.Bool;
                Next();
            }
            else if (Match(Qlx.CLOB, Qlx.NCLOB))
            {
                r = r0 = Domain.Char;
                Next();
            }
            else if (Match(Qlx.BLOB))
            {
                r = r0 = Domain.Blob;
                Next();
            }
            else if (Match(Qlx.DATE, Qlx.TIME, Qlx.TIMESTAMP, Qlx.INTERVAL, Qlx.DATETIME))
            {
                Domain dr = r0 = Domain.Timestamp;
                switch (tok)
                {
                    case Qlx.DATE: dr = Domain.Date; break;
                    case Qlx.TIME: dr = Domain.Timespan; break;
                    case Qlx.DATETIME:
                    case Qlx.TIMESTAMP: dr = Domain.Timestamp; break;
                    case Qlx.INTERVAL: dr = Domain.Interval; break;
                }
                Next();
                if (Match(Qlx.YEAR, Qlx.DAY, Qlx.MONTH, Qlx.HOUR, Qlx.MINUTE, Qlx.SECOND))
                    dr = ParseIntervalType();
                r = dr;
            }
            else if (Match(Qlx.VECTOR))
            {
                r = r0 = Domain.Vector;
                Next();
            }
            else if (Match(Qlx.REF))
            {
                r = r0 = Domain.Ref;
                Next();
            }
            else if (Match(Qlx.DOCUMENT))
            {
                r = r0 = Domain.Document;
                Next();
            }
            else if (Match(Qlx.DOCARRAY))
            {
                r = r0 = Domain.DocArray;
                Next();
            }
            else if (Match(Qlx.CHECK))
            {
                r = r0 = Domain._Rvv;
                Next();
            }
            else if (Match(Qlx.OBJECT))
            {
                r = r0 = Domain.ObjectId;
                Next();
            } 
            else if (Match(Qlx.IDENTITY))
            {
                r = r0 = Domain.Identity;
                Next();
            }
            if (r.kind == Qlx.Null)
                return Domain.Null; // not a standard type
            if (r == r0)
                return r0; // completely standard
            // see if we know this type
            if (cx._Ob(cx.db.Find(r)?.defpos ?? -1L) is Domain nr
                && r.CompareTo(nr) == 0)
                return (Domain)cx.Add(nr);
            if (cx.newTypes.Contains(r) && cx.obs[cx.newTypes[r]] is Domain ns)
                return (Domain)cx.Add(ns);
            var pp = new PDomain(r, cx.db.nextPos, cx);
            cx.Add(pp);
            return (Domain)cx.Add(pp.domain);
        }
        /// <summary>
		/// IntervalType = 	INTERVAL IntervalField [ TO IntervalField ] .
		/// IntervalField = 	YEAR | MONTH | DAY | HOUR | MINUTE | SECOND ['(' int ')'] .
        /// </summary>
        /// <param name="q">The Domain being specified</param>
        /// <returns>the modified object type</returns>
        Domain ParseIntervalType()
        {
            Qlx start = Mustbe(Qlx.YEAR, Qlx.DAY, Qlx.MONTH, Qlx.HOUR, Qlx.MINUTE, Qlx.SECOND);
            var d = Domain.Interval;
            var m = d.mem + (Domain.Start, start);
            if (tok == Qlx.LPAREN)
            {
                Next();
                var p1 = lxr.val;
                Mustbe(Qlx.INTEGERLITERAL);
                m += (Domain.Scale, p1.ToInt() ?? 0);
                if (start == Qlx.SECOND && tok == Qlx.COMMA)
                {
                    Next();
                    var p2 = lxr.val;
                    Mustbe(Qlx.INTEGERLITERAL);
                    m += (Domain.Precision, p2.ToInt() ?? 0);
                }
                Mustbe(Qlx.RPAREN);
            }
            if (Match(Qlx.TO))
            {
                Next();
                Qlx end = Mustbe(Qlx.YEAR, Qlx.DAY, Qlx.MONTH, Qlx.HOUR, Qlx.MINUTE, Qlx.SECOND);
                m += (Domain.End, end);
                if (end == Qlx.SECOND && tok == Qlx.LPAREN)
                {
                    Next();
                    var p2 = lxr.val;
                    Mustbe(Qlx.INTEGERLITERAL);
                    m += (Domain.Precision, p2.ToInt() ?? 0);
                    Mustbe(Qlx.RPAREN);
                }
            }
            return (Domain)d.New(m);
        }
        /// <summary>
        /// Handle ROW type or TABLE type in Type specification.
        /// </summary>
        /// <returns>The RowTypeSpec</returns>
        internal Domain ParseRowTypeSpec(BTree<long,object> m)
        {
            var k = (Qlx)(m[Domain.Kind] ?? Qlx.NO);
            var nst = cx.db.nextStmt;
            Ident? pn = (Ident?)m[DBObject._Ident];
            var under = (CTree<Domain,bool>)(m[Domain.Under]??CTree<Domain,bool>.Empty);
            var dt = (Domain)(m[DBObject._Domain]??Domain.Null);
            if (tok == Qlx.Id)
            {
                var id = new Ident(this);
                Next();
                if (cx.GetObject(id.ident) is not Domain ob)
                    throw new DBException("42107", id.ident).Mix();
                return ob;
            }
            var lp = LexDp();
            var ns = BList<(Ident, Domain, string, TMetadata)>.Empty;
            // sm is also used for the RestView case
            var sm = Names.Empty;
            for (var b = under.First(); b != null; b = b.Next())
            {
                // no longer require uniqueness in hierarchy (despite rules in GQL v1)
                var hm = (b.key() as Table)?.names ?? Names.Empty;
                sm += hm;
                for (var c = hm.First(); c != null; c = c.Next())
                    if (c.value().Item2 is long mp && cx.obs[mp] is DBObject om
                        && om.infos[cx.role.defpos] is ObInfo mm)
                    {
                        var im = new Ident(c.key(), mp);
                        ns += (im, om.domain, "", mm.metadata);
                    }
                if (b.key() is Table be && be.colRefs.Count > 1L)
                    k = Qlx.EDGETYPE;
                if (cx._Ob(b.key().defpos) is Table && k != Qlx.EDGETYPE)
                    k = Qlx.NODETYPE;
            }
            var sl = lxr.start;
            Mustbe(Qlx.LPAREN);
            for (var n = 0; ; n++)
            {
                var mm = BTree<long, object>.Empty;
                if (pn != null)
                    mm += (DBObject._Ident, pn);
                var mi = ParseMember(mm);
                ns += mi;
                if (tok != Qlx.COMMA)
                    break;
                Next();
            }
            Mustbe(Qlx.RPAREN);
            var ic = new Ident(new string(lxr.input, sl, lxr.start - sl), lp);
            m += (DBObject.Definer, cx.role.defpos);
            var oi = new ObInfo(ic.ident, Grant.AllPrivileges);
            m += (DBObject.Infos, new BTree<long, ObInfo>(cx.role.defpos, oi));
            var st = cx.db.nextPos;
            string tn = (pn is not null) ? pn.ident : ic.ident;
            if (k == Qlx.VIEW)
                dt = (Domain)cx.Add(new Domain(st, cx, Qlx.VIEW, BList<DBObject>.Empty));
            else if (k == Qlx.TABLE)
                dt = (Domain)cx.Add(new Table(lp, m));
            else if (pn!=null)
                dt = Domain.TypeSpec.New(pn, under, st, cx) ?? throw new PEException("PE40407");
            m += (DBObject._Domain, dt);
            if (k==Qlx.TYPE || k==Qlx.TABLE)
                m += (TableColumn._Table, dt.defpos);
            if (k != Qlx.ROW)
                pn ??= new Ident("", lp);
            var ms = dt.representation;
            var rt = dt.rowType;
            var ls = CTree<long, string>.Empty;
            var sb = new StringBuilder();
            var cm = '(';
            var j = 0;
            for (var b = ns.First(); b != null; b = b.Next(), j++)
            {
                var (nm, dm, ss, md) = b.value();
                md += (Qlx.OPTIONAL, TBool.False);
                if ((k == Qlx.TYPE || k == Qlx.NODETYPE || k == Qlx.EDGETYPE) && pn != null)
                {
                    //ms += (nm.uid, dm);
                    var np = cx.db.nextPos;
                    var pc = new PColumn3((Table)dt, nm.ident, dm, "", md, nst, np, cx);
                    cx.Add(pc);
                    ms += (pc.defpos, dm);
                    sm += (nm.ident, (nm.lp, pc.defpos));
                    rt += ((int)rt.Count,pc.defpos);
                    cx.names += (pn.ident, (nm.lp, pc.defpos));
                    sb.Append(cm); cm = ',';
                    sb.Append(nm.ident);
                }
                else if (pn != null && pn.ident != "")
                {
                    var se = new SqlElement(nm, BList<Ident>.Empty, cx, pn, dm);
                    cx.Add(se);
                    ms += (se.defpos, dm);
                    sm += (nm.ident, (nm.lp, se.defpos));
                    rt += ((int)rt.Count,se.defpos);
                    cx.names += (pn.ident, (nm.lp, pn.uid));
                }
                else // RestView
                {
                    var sp = nm.uid;
                    rt += ((int)rt.Count,sp);
                    ms += (sp, dm);
                    sm += (nm.ident, (nm.lp, sp));
                    ls += (sp, nm.ident);
                }
            }
            if (k == Qlx.LPAREN && cx.role.dbobjects[tn] is long p && p > 0L)
                return (Domain)(cx._Ob(p) ?? throw new DBException("42105").Add(Qlx.DOMAIN));
            dt = cx._Ob(dt.defpos) as Domain ?? throw new DBException("42105").Add(Qlx.DOMAIN);
            cx.Add(dt);
            oi += (ObInfo._Names, sm);
            oi += (ObInfo.Name, tn);
            var r = (Domain)dt.New(st, new BTree<long, object>(Domain.Kind, k)
                + (ObInfo.Name, tn) + (DBObject.Definer, cx.role.defpos)
                + (DBObject.Infos, new BTree<long, ObInfo>(cx.role.defpos, oi))
                + (Domain.Under, under) + (ObInfo._Names, sm)
                + (Domain.RowType, rt) + (Domain.Representation, ms));
            var us = "";
            var um = TMetadata.Empty;
            for (var a = under?.First(); a != null; a = a.Next())
                if (cx._Ob(a.key().defpos) is Table tu && tu.infos[tu.definer] is ObInfo ti)
                {
                    for (var b = tu.indexes.First(); b != null; b = b.Next())
                        for (var c = b.value().First(); c != null; c = c.Next())
                            if (cx._Ob(c.key()) is Level3.Index x && dt is Table t)
                            {
                                cx.Add(new PIndex(t.name + "." + x.name, t, b.key(), 0, cx.db.nextPos, cx.db));
                                r = (Domain)(cx._Ob(r.defpos) ?? dt);
                            }
                    r += (Domain.Constraints, tu.constraints);
                    um += ti.metadata;
                    us = um.ToString();
                }
            if (us != "")
            {
                (cx,var o) = dt.Add(cx, um);
                dt = (Domain)o;
            }
            if (pn == null || pn.ident == "") // RestView
                r = r + (ObInfo._Names, sm) + (RestView.NamesMap, ls);
            cx.Add(r);
            if (dt is Table)
            {
                r += (DBObject._Framing, new Framing(cx, -1L));
                cx.Add(r);
                cx.Add(r.framing);
            }
            else
                cx.Add(new Framing(cx, nst));
            return r;
        }
        // Member = id Type [DEFAULT TypedValue] Collate .
		(Ident, Domain, string, TMetadata) ParseMember(BTree<long,object> mm)
        {
            var pn = (Ident?)mm[DBObject._Ident]; // the parent of this member
            var dt = (Domain)(mm[DBObject._Domain] ?? Domain.TableType);
            var k = (Qlx)(mm[Domain.Kind] ?? Qlx.NO);
            Ident? n = null;  // the name of the member
            StartDataType();
            if (tok == Qlx.Id)
            {
                n = new Ident(this);
                Next();
            }
            else if (Match(Qlx.FROM, Qlx.TO, Qlx.WITH))
            {
                n = new Ident(this);
                n = new Ident(tok.ToString(),n.uid);
                tok = Qlx.Id;
                Next();
            }
            var dm = ParseDataType(pn); // dm is domain of the member
            if (tok == Qlx.Id && n == null)
                throw new DBException("42000", dm);
            var m = new BTree<long, object>(DBObject._Domain, dm);
            if (cx._Ob((long)(mm[TableColumn._Table] ?? -1L)) is Table tb)
                m += (TableColumn._Table, tb.defpos);
            if (Match(Qlx.DEFAULT))
            {
                Next();
                if (Match(Qlx.VALUE))
                    Next();
                int st = lxr.start;
                var v = dm.Parse(new Scanner(-1L, lxr.val.ToString().ToCharArray(), 0, cx))
                    ?? throw new DBException("42161", Qlx.VALUE);
                var ds = new string(lxr.input, st, lxr.start - st);
                Next();
                dm = dm + (Domain.Default, v) + (Domain.DefaultString, ds);
            }
            if (Match(Qlx.COLLATE))
                dm += (Domain.Culture, ParseCollate());
            string ms = "";
            var md = TMetadata.Empty;
            if (StartMetadata(Qlx.COLUMN) ||Match(Qlx.PRIMARY, Qlx.FOREIGN, Qlx.UNIQUE, Qlx.KEY))
                (ms,md) = ParseMetadata(Qlx.COLUMN,m + 
                    (DBObject.Defpos,n?.uid??-1L));
            if (n == null || dm == null || md == null)
                throw new DBException("42000", "Member");
            return (n, dm, ms, md);
        }
        /// <summary>
        /// Parse a precision
        /// </summary>
        /// <param name="r">The SqldataType</param>
        /// <returns>the updated object type</returns>
		Domain ParsePrecPart(Domain r)
        {
            if (tok == Qlx.LPAREN)
            {
                Next();
                if (lxr.val is TInt it)
                {
                    int prec = (int)it.value;
                    r += (Domain.Precision, prec);
                }
                Mustbe(Qlx.INTEGERLITERAL);
                Mustbe(Qlx.RPAREN);
            }
            return r;
        }
        /// <summary>
        /// Parse a precision and scale
        /// </summary>
        /// <param name="r">The sqldatatype</param>
        /// <returns>the updated object type</returns>
		Domain ParsePrecScale(Domain r)
        {
            if (tok == Qlx.LPAREN)
            {
                Next();
                if (lxr.val is TInt it && it is TInt i)
                {
                    int prec = (int)i.value;
                    r += (Domain.Precision, prec);
                }
                Mustbe(Qlx.INTEGERLITERAL);
                if (tok == Qlx.COMMA)
                {
                    Next();
                    if (lxr.val is TInt jt && jt is TInt j)
                    {
                        int scale = (int)j.value;
                        r += (Domain.Scale, scale);
                    }
                    Mustbe(Qlx.INTEGERLITERAL);
                }
                Mustbe(Qlx.RPAREN);
            }
            return r;
        }
        /// <summary>
        /// Rename =SET ObjectName[Signature] TO id .
        /// </summary>
        /// <returns>the executable</returns>
		void ParseSqlSet()
        {
            // Rename
            Ident? n;
            Match(Qlx.DOMAIN, Qlx.ROLE, Qlx.VIEW, Qlx.TYPE);
            MethodModes();
            DBObject? ob;
            if (Match(Qlx.TABLE, Qlx.DOMAIN, Qlx.ROLE, Qlx.VIEW, Qlx.TYPE))
            {
                Next();
                n = new Ident(this);
                Mustbe(Qlx.Id);
                ob = cx._Ob(cx.role.dbobjects[n.ident])
                    ?? cx._Ob(cx.db.roles[n.ident])
                    ?? throw new DBException("42107", n.ident);
                var oi = ob.infos[cx.db.role.defpos] ?? ob.infos[ob.definer]
                    ?? throw new DBException("42105").Add(Qlx.ROLE);
                ob += (DBObject.Infos, oi + (ObInfo.Name, n.ident));
                cx.Add(ob);
            }
            else
            {
                bool meth = false;
                PMethod.MethodType mt = PMethod.MethodType.Instance;
                if (Match(Qlx.OVERRIDING, Qlx.STATIC, Qlx.INSTANCE, Qlx.CONSTRUCTOR))
                {
                    switch (tok)
                    {
                        case Qlx.OVERRIDING: mt = PMethod.MethodType.Overriding; break;
                        case Qlx.STATIC: mt = PMethod.MethodType.Static; break;
                        case Qlx.CONSTRUCTOR: mt = PMethod.MethodType.Constructor; break;
                    }
                    Next();
                    Mustbe(Qlx.METHOD);
                    meth = true;
                }
                else if (Match(Qlx.METHOD))
                    meth = true;
                else if (!Match(Qlx.PROCEDURE, Qlx.FUNCTION))
                    throw new DBException("42126").Mix();
                Next();
                n = new Ident(this);
                var nid = n.ident;
                Mustbe(Qlx.Id);
                var a = CList<Domain>.Empty;
                if (tok == Qlx.LPAREN)
                {
                    Next();
                    a += ParseDataType();
                    while (tok == Qlx.COMMA)
                    {
                        Next();
                        a += ParseDataType();
                    }
                    Mustbe(Qlx.RPAREN);
                }
                if (meth)
                {
                    Ident? type = null;
                    if (mt == PMethod.MethodType.Constructor)
                        type = new Ident(nid, 0L);
                    if (tok == Qlx.FOR)
                    {
                        Next();
                        type = new Ident(this);
                        Mustbe(Qlx.Id);
                    }
                    if (type == null)
                        throw new DBException("42134").Mix();
                    if (cx.role is not Role ro ||
                        cx.GetObject(type.ident) is not DBObject ot ||
                        ot.infos[ro.defpos] is not ObInfo oi)
                        throw new DBException("42105").Add(Qlx.OBJECT);
                    ob = (Method?)cx._Ob(oi.methodInfos[n.ident]?[a] ?? -1L);
                }
                else
                    ob = cx.GetProcedure(LexDp(), n.ident, a);
                if (ob == null)
                    throw new DBException("42135", n.ident).Mix();
                Mustbe(Qlx.TO);
                var nm = new Ident(this);
                Mustbe(Qlx.Id);
                if (cx.parse == ExecuteStatus.Obey && cx.db is Transaction tr)
                {
                    var pc = new Change(ob.defpos, nm.ident, tr.nextPos, cx);
                    cx.Add(pc);
                }
            }
        }
		internal QueryStatement ParseSelectStatement(BTree<long, object> m)
        {
            var on = cx.names;
            cx.names = cx.anames;
            if (m[ObInfo._Names] is Names nn)
                cx.names += nn;
            var xp = (Domain)(m[DBObject._Domain] ?? Domain.Null);
            var lp = LexDp();
            RowSet left, right;
            if (!m.Contains(DBObject.Scope))
                m += (DBObject.Scope, LexLp());
            left = ParseRowSetTerm(m);
            while (Match(Qlx.UNION, Qlx.EXCEPT))
            {
                Qlx op = tok;
                Next();
                Qlx md = Qlx.DISTINCT;
                if (Match(Qlx.ALL, Qlx.DISTINCT))
                {
                    md = tok;
                    Next();
                }
                right = ParseRowSetTerm(m);
                left = new CompositeRowSet(cx.GetUid(), cx, xp, left, right, md == Qlx.DISTINCT, op);
                if (md == Qlx.DISTINCT)
                    left += (RowSet.Distinct, true);
            }
            var ois = left.ordSpec;
            var nis = ParseOrderClause(left, ois, m);
            left = (RowSet)(cx.obs[left.defpos] ?? throw new PEException("PE20701"));
            if (ois.CompareTo(nis) != 0)
                left = left.Sort(cx, nis, false);
            if (Match(Qlx.FETCH, Qlx.FIRST))
            {
                var n = FetchFirstClause();
                if (n > 0)
                    left = new RowSetSection(cx, left, 0, n);
            }
            var qs = new QueryStatement(cx.GetUid(),
                m+(QueryStatement.Result,left.defpos)+(DBObject._Domain,left));
            cx.Add(qs);
            cx.result = left;
            cx.names += on;
            return qs;
        }
        internal int FetchFirstClause()
        {
            if (Match(Qlx.FETCH))
                Next();
            var n = 1;
            Mustbe(Qlx.FIRST);
            var o = lxr.val;
            Match(Qlx.ROW);
            if (tok == Qlx.INTEGERLITERAL)
            {
                n = o.ToInt() ?? 1;
                Next();
                Match(Qlx.ROWS);
                Mustbe(Qlx.ROWS);
            }
            else
                Mustbe(Qlx.ROW);
            Match(Qlx.ONLY);
            Mustbe(Qlx.ONLY);
            return n;
        }
        /// <summary>
		/// QueryTerm = QueryPrimary | QueryTerm INTERSECT [ ALL | DISTINCT ] QueryPrimary .
        /// A simple tble query is defined (SQL2003-02 14.1SR18c) as a CursorSpecification 
        /// in which the QueryExpression is a QueryTerm that is a QueryPrimary that is a QuerySpecification.
        /// </summary>
        /// <param name="t">the expected object type</param>
        /// <returns>the RowSet</returns>
		RowSet ParseRowSetTerm(BTree<long, object> m)
        {
            var xp = m[DBObject._Domain] as Domain ?? Domain.Null;
            RowSet left, right;
            left = ParseQueryPrimary(m);
            while (Match(Qlx.INTERSECT))
            {
                var lp = LexDp();
                Next();
                Qlx d = Qlx.DISTINCT;
                if (Match(Qlx.ALL, Qlx.DISTINCT))
                {
                    d = tok;
                    Next();
                }
                right = ParseQueryPrimary(m);
                left = new CompositeRowSet(lp, cx, xp, left, right, d == Qlx.DISTINCT, Qlx.INTERSECT);
                if (d == Qlx.DISTINCT)
                    left += (RowSet.Distinct, true);
            }
            return (RowSet)cx.Add(left);
        }
		RowSet ParseQueryPrimary(BTree<long, object> m)
        {
            var xp = m[DBObject._Domain] as Domain ?? Domain.Null;
            var lp = LexDp();
            var ap = (long)(m[DBObject.Scope]?? 0L);
            RowSet qs;
            switch (tok)
            {
                case Qlx.LPAREN:
                    Next();
                    qs = ParseSelectStatement(m).domain as RowSet??throw new DBException("42000");
                    Mustbe(Qlx.RPAREN);
                    break;
                case Qlx.RETURN:
                case Qlx.YIELD:
                case Qlx.SELECT: // query specification
                    qs = ParseQueryExpression(m);
                    break;
                case Qlx.WITH:
                case Qlx.MATCH:
                    ParseMatchStatement(m);
                    qs = (RowSet)(cx.result ?? new TrivialRowSet(cx, ap, Domain.Row));
                    break;
                case Qlx.VALUES:
                    var v = CList<long>.Empty;
                    Qlx sep = Qlx.COMMA;
                    while (sep == Qlx.COMMA)
                    {
                        Next();
                        var llp = LexDp();
                        Mustbe(Qlx.LPAREN);
                        var x = ParseSqlValueList(m+(QueryList,true));
                        Mustbe(Qlx.RPAREN);
                        v += cx.Add(new SqlRow(llp, cx, xp, x)).defpos;
                        sep = tok;
                    }
                    qs = (RowSet)cx.Add(new SqlRowSet(lp, cx, xp, v));
                    break;
                case Qlx.TABLE:
                    Next();
                    Ident ic = new(this);
                    Mustbe(Qlx.Id);
                    var tb = cx.GetObject(ic.ident) as Table;
                    if (tb is null && long.TryParse(ic.ident, out var tp))
                        tb = cx._Ob(tp) as Table;
                    if (tb is null)
                        throw new DBException("42107", ic.ident);
                    qs = tb.RowSets(ic, cx, tb, ic.uid, ap, Grant.Privilege.Select);
                    break;
                default:
                    throw new DBException("42127").Mix();
            }
            return (RowSet)cx.Add(qs);
        }
		Domain ParseOrderClause(RowSet rs, Domain ord, BTree<long, object> m)
        {
            if (tok != Qlx.ORDER)
                return ord;
            var on = cx.names;
            var lp = LexDp();
            var ap = LexLp();
            cx.defs += (lp,cx.names);
            Next();
            Mustbe(Qlx.BY);
            var bs = BList<DBObject>.Empty;
            for (var b = ord.rowType.First(); b != null; b = b.Next())
                bs += cx._Ob(b.value()) ?? SqlNull.Value;
            var lb = Match(Qlx.LPAREN);
            if (lb)
                Next();
            var mi = m +  (DBObject._Domain, Domain.Content);
            var oi = (QlValue?)cx._Ob(ParseOrderItem(mi))??throw new DBException("42000");
            bs += Simplify(cx,oi,rs);
            while (tok == Qlx.COMMA)
            {
                Next();
                oi = (QlValue?)cx._Ob(ParseOrderItem(mi)) ?? throw new DBException("42000");
                bs += Simplify(cx,oi,rs);
            }
            if (lb)
                Mustbe(Qlx.RPAREN);
            cx.defs -= lp;
            cx.names = on;
            return new Domain(cx.GetUid(), cx, Qlx.ROW, bs, bs.Length);
        }
        static QlValue Simplify(Context cx,QlValue oi,RowSet rs)
        {
            if (oi is SqlTreatExpr te)
            {
                var v = (QlValue?)cx._Ob(te.val)??SqlNull.Value;
                var w = Simplify(cx, v, rs);
                if (v != w)
                    return (QlValue)cx.Add(new SqlTreatExpr(te.defpos, w, te.domain));
            }
            for (var b = rs.rowType.First(); b != null; b = b.Next())
                if (cx._Ob(b.value()) is QlValue e && oi._MatchExpr(cx, e, rs))
                    oi = e;
            return oi;
        }
        /// <summary>
        /// This version is for WindowSpecifications
        /// </summary>
        /// <param name="ord"></param>
        /// <returns></returns>
        Domain ParseOrderClause(BTree<long,object> m)
        {
            var ord = (Domain)(m[DBObject._Domain] ?? Domain.Row);
            if (tok != Qlx.ORDER)
                return ord;
            Next();
            Mustbe(Qlx.BY);
            var mm = new BTree<long, object>(NestedStatement.WfOK, false);
            var bs = BList<DBObject>.Empty;
            for (var b = ord.rowType.First(); b != null; b = b.Next())
                bs += cx._Ob(b.value()) ?? SqlNull.Value;
            bs += cx._Ob(ParseOrderItem(mm)) ?? SqlNull.Value;
            while (tok == Qlx.COMMA)
            {
                Next();
                bs += cx._Ob(ParseOrderItem(mm)) ?? SqlNull.Value;
            }
            return new Domain(cx.GetUid(), cx, Qlx.ROW, bs, bs.Length) - Domain.Aggs;
        }
        /// <summary>
		/// CList<long> =  TypedValue [ ASC | DESC ] [ NULLS ( FIRST | LAST )] .
        /// </summary>
        /// <param name="wfok">whether to allow a window function</param>
        /// <returns>an OrderItem</returns>
		internal long ParseOrderItem(BTree<long,object> m)
        {
            var v = ParseSqlValue(m);
            var dt = v.domain;
            var a = Qlx.ASC;
            var n = Qlx.NULL;
            if (Match(Qlx.ASC))
                Next();
            else if (Match(Qlx.DESC))
            {
                a = Qlx.DESC;
                Next();
            }
            if (Match(Qlx.NULLS))
            {
                Next();
                if (Match(Qlx.FIRST))
                    Next();
                else if (tok == Qlx.LAST)
                {
                    n = Qlx.LAST;
                    Next();
                }
            }
            if (a == v.domain.AscDesc && n == v.domain.nulls)
                return v.defpos;
            if (dt.defpos < Transaction.Analysing)
                dt = (Domain)dt.Relocate(cx.GetUid());
            dt += (Domain.Descending, a);
            dt += (Domain.NullsFirst, n);
            cx.Add(dt);
            return cx.Add(new SqlTreatExpr(cx.GetUid(), v, dt)).defpos;
        }
        /// <summary>
		/// RowSetSpec = SELECT [ALL|DISTINCT] SelectList [INTO Targets] TableExpression .
        /// Many identifiers in the selectList will be resolved in the TableExpression.
        /// This select tree and tableExpression may both contain queries.
        /// </summary>
        /// <param name="t">the expected object type</param>
        /// <returns>The RowSetSpec</returns>
		RowSet ParseQueryExpression(BTree<long,object> m)
        {
            var xp = m[DBObject._Domain] as Domain ?? Domain.Content;
            var id = new Ident(this);
            if (!m.Contains(DBObject.Scope))
                m += (DBObject.Scope, id.lp);
            var d = false;
            Domain dm;
            var os = (CTree<long, bool>)(m[RowSet._Operands] ?? CTree<long, bool>.Empty);
            if (cx.role.dbobjects[lxr.val.ToString()] is long d0 && d0 == 0L)
            {
                Mustbe(Qlx.SELECT, Qlx.RETURN, Qlx.YIELD);
                var on = cx.names;
                if (m[ObInfo._Names] is Names nn)
                    cx.names += nn;
                var lp = LexDp();
                d = ParseDistinctClause();
                (var ps,dm) = ParseSelectList(id.uid, m);
                os += ps;
                cx.Add(dm);
                cx.names += on;
            }
            else
                dm = (Domain)(cx.db.objects[d0] ?? throw new PEException("PE10000"));
            RowSet te = ParseTableExpression(id.uid, m + (DBObject._Domain, dm) 
                + (DBObject.Scope,id.lp) + (RowSet._Operands,os));
            te = (SelectRowSet?)cx.obs[te.defpos] ?? throw new PEException("PE1967");
            if (d)
                te = new DistinctRowSet(cx, te);
            return te;
        }
        /// <summary>
        /// [DISTINCT|ALL]
        /// </summary>
        /// <returns>whether DISTINCT has been specified</returns>
		bool ParseDistinctClause()
        {
            bool r = false;
            if (tok == Qlx.DISTINCT)
            {
                Next();
                r = true;
            }
            else if (tok == Qlx.ALL)
                Next();
            return r;
        }
        /// <summary>
		/// SelectList = '*' | SelectItem { ',' SelectItem } .
        /// </summary>
        /// <param name="dp">The position of the SELECT keyword</param>
        /// <param name="xp">the expected valueType type, or Domain.Content</param>
        /// <returns>a "Domain" whose rowtype may contain SqlReviews for local keymap</returns> 
		(CTree<long,bool>,Domain) ParseSelectList(long dp, BTree<long, object> m)
        {
            QlValue v;
            var os = CTree<long, bool>.Empty;
            m -= ObInfo.Name;
            var dm = m[DBObject._Domain] as Domain ?? Domain.Content;
            var b = dm.First();
            var ns = m[View.NameList] as BList<string>;
            var c = ns?.First();
            m -= ObInfo._Names;
            if (!m.Contains(DBObject.Scope))
                m += (DBObject.Scope, dp);
            var vs = BList<DBObject>.Empty;
            v = ParseSelectItem(dp, dm, b, c, m);
            os += v.Operands(cx);
            if (v is not null) // star items do not have a value to add at this stage
                vs += v;
            while (tok == Qlx.COMMA)
            {
                Next();
                b = b?.Next();
                c = c?.Next();
                v = ParseSelectItem(dp, dm, b, c, m);
                if (v is not null)
                {
                    vs += v;
                    os += v.Operands(cx);
                }
            }
            return (os,(Domain)cx.Add(new Domain(cx.GetUid(), cx, Qlx.TABLE, vs, vs.Length)));
        }
        QlValue ParseSelectItem(long q, Domain dm, ABookmark<int,long>? b, ABookmark<int,string>? c, BTree<long, object> m)
        {
            Domain cd = Domain.Content;
            if (b?.value() is long p)
                cd = dm.representation[p] ?? cd;
            var cn = c?.value() ?? "";
            return ParseSelectItem(q, m + (DBObject._Domain, cd) + (ObInfo.Name, cn));
        }
        /// <summary>
		/// SelectItem = * | (Scalar [AS id ]) | (RowValue [.*] [AS IdList]) .
        /// </summary>
        /// <param name="q">the query being parsed</param>
        /// <param name="t">the expected object type for the query</param>
        /// <param name="pos">The position in the SelectList</param>
        /// <param name="ap">ambient limit in names: e.g. 0L allow all, LexLp() allow none</param>
        QlValue ParseSelectItem(long q, BTree<long, object> m)
        {
            Ident alias;
            QlValue v;
            if (tok == Qlx.TIMES)
            {
                var lp = LexDp();
                Next();
                v = new SqlStar(lp, cx, -1L);
            }
            else
            {
                v = ParseSqlValue(m + (NestedStatement.WfOK,true));
                if (v is SqlReview)
                    cx.undefined += (v.defpos,cx.sD);
                if (q >= 0)
                    v = (QlValue)v.AddFrom(cx, q);
            }
            if (tok == Qlx.AS && lxr.ch != '/' && lxr.ch != '.') // catref)
            {
                Next();
                alias = new Ident(this);
                var n = v.name;
                var nv = v;
                if (n == "")
                    nv += (ObInfo.Name, alias.ident);
                else
                    nv += (DBObject._Alias, alias.ident);
                if (cx.Lookup(alias).Item1 is QlValue ov)
                {
                    var v0 = nv;
                    nv = (QlValue)nv.Relocate(ov.defpos);
                    cx.Replace(v0, nv);
                }
                else
                    cx.Add(nv);
                cx.Add(alias.ident, alias.lp, v);
                cx.Add(nv);
                Mustbe(Qlx.Id);
                v = nv;
            }
            else
                cx.Add(v);
            return v;
        }
        /// <summary>
		/// TableExpression = FromClause [ WhereClause ] [ GroupByClause ] [ HavingClause ] [WindowClause] .
        /// The ParseFromClause is called before this
        /// </summary>
        /// <param name="q">the query</param>
        /// <param name="t">the expected object type</param>
        /// <param name="ap">ambient limit in names: e.g. 0L allow all, LexLp() allow none</param>
        /// <returns>The TableExpression</returns>
		SelectRowSet ParseTableExpression(long lp, BTree<long, object> m)
        {
            var d = m[DBObject._Domain] as Domain ?? Domain.TableType;
            RowSet fm = ParseFromClause(lp, m);
            if (cx._Ob(d.defpos) is not Domain dm)
                throw new PEException("PE50310");
            var mf = fm.mem;
            for (var b = fm.SourceProps.First(); b is not null; b = b.Next())
                if (b.value() is long p)
                    mf -= p;
            mf += (RowSet._Source, fm.defpos);
            var vs = BList<DBObject>.Empty;
            var ns = dm.names;
            var ap = (long)(m[DBObject.Scope] ?? 0L);
            for (var b = dm.rowType.First(); b != null; b = b.Next())
                if (b.value() is long p && cx.obs[p] is QlValue sv
                    && sv.Verify(cx))
                {
                    (var ls, mf) = sv.Resolve(cx, fm, mf, ap);
                    vs += ls;
                    if (sv.NameFor(cx) is string sn)
                        ns += (sn, (ap,p));
                } 
            for (var b = cx.undefined.First(); b != null; b = b.Next())
            {
                var k = b.key();
                var ob = cx.obs[k];
                if (ob is QlValue sv && k>=ap && fm is RowSet rf)
                    sv.Resolve(cx, rf, BTree<long, object>.Empty, ap);
                else if (ob?.id is Ident ic && ob is ForwardReference fr
                    && cx.Lookup(ic.ident) is DBObject tt)
                {
                    if (tt is RowSet nb)
                    {
                        for (var c = fr.subs.First(); c != null; c = c.Next())
                            if (cx.obs[c.key()] is QlValue su && su.name is not null
                                && cx.obs[nb.names[su.name].Item2] is QlValue ru)
                            {
                                cx.Replace(su, ru);
                                cx.undefined -= su.defpos;
                            }
                        cx.Replace(ob, nb);
                        cx.undefined -= k;
                        cx.NowTry();
                    }
                    for (var c = fr.subs.First(); c != null; c = c.Next())
                        if (cx.obs[c.key()] is Domain os && os.id != null)
                        {
                            var (iiy, _) = cx.Lookup(os.id);
                            if (iiy is Domain oy)
                            {
                                cx.Replace(os, oy);
                                cx.undefined -= c.key();
                                cx.NowTry();
                            }
                        }
                }
            }
            fm = (RowSet)(cx.obs[fm.defpos] ?? throw new PEException("PE1666"));
            var ds = vs.Length;
            for (var b = fm.rowType.First(); b != null; b = b.Next())
                if (b.value() is long p && cx.obs[p] is QlValue v && !fm.representation.Contains(p))
                {
                    if (v.NameFor(cx) is string sn && dm.names.Contains(sn))
                        continue;
                    vs += v;
                } 
            dm = new Domain(dm.defpos, cx, Qlx.TABLE, vs, ds);
            cx.Add(dm);
            fm = (RowSet)(cx.obs[fm.defpos] ?? throw new PEException("PE2001"));
            return ParseSelectRowSet(
                new BTree<long,object>(DBObject._Domain,new SelectRowSet(ap,lp, cx, dm, fm, mf)));
        }
        SelectRowSet ParseSelectRowSet(BTree<long,object> m)
        {
            var r = m[DBObject._Domain] as SelectRowSet?? throw new PEException("PE20951");
            var gc = Domain.Null;
            var gg = new GroupSpecification(cx.GetUid(), BTree<long, object>.Empty);
            if (r.aggs != CTree<long, bool>.Empty)
                m += (Domain.Aggs, r.aggs);
            if (tok == Qlx.WHERE) // oddly, these clauses are part of GQL syntax
            {
                var wc = ParseWhereClause(m) ?? throw new DBException("42161", "condition");
                var wh = new BTree<long, object>(RowSet._Where, wc);
                m += wh;
                ((RowSet)(cx.obs[r.source] ?? throw new PEException("PE2002"))).Apply(wh, cx);
            }
            // tolerate a group specification in non-aggregating queries
            // e.g. where SUM etc are just for path binding arrays
            if (tok == Qlx.GROUP)
            {
                if (ParseGroupClause(r) is GroupSpecification gs)
                {
                    gc = gs.Cols(cx, r);
                    gg = gs;
                    if (r.aggs.Count != 0)
                    {
                        m += (RowSet.Group, gs.defpos);
                        m += (RowSet.GroupCols, gc);
                    }
                }
            }
            if (tok == Qlx.HAVING)
            {
                if (r.aggs == CTree<long, bool>.Empty)
                    throw new DBException("42128", "HAVING");
                if (r.aggs.Count != 0)
                    m += (RowSet.Having, ParseHavingClause(m));
                else
                {
                    var wh = r.where + (CTree<long, bool>)(m[RowSet._Where] ?? CTree<long, bool>.Empty)
                        + ParseHavingClause(m);
                    m += (RowSet._Where, wh);
                }
            }
            // a following order and page statement can handle <order by clause, offset clause and limit clause
            if (r.aggs.Count > 0 && cx.conn._tcp is not null)
            {
                // check for agged or grouped
                var os = CTree<long, bool>.Empty;
                var na = r.aggs;
                var gd = CTree<long, bool>.Empty;
                for (var b = na.First(); b != null; b = b.Next())
                    if (cx.obs[b.key()] is QlValue x)
                        gd += x.Operands(cx);
                for (var b = r.rowType.First(); b != null && b.key() < r.display; b = b.Next())
                    if (b.value() is long p && cx.obs[p] is QlValue x)
                        os += x.ExposedOperands(cx, gd, gc);
                for (var b = r.where.First(); b != null && b.key() < r.display; b = b.Next())
                    if (cx.obs[b.key()] is QlValue x)
                        os += x.ExposedOperands(cx, gd, gc);
                for (var b = r.having.First(); b != null && b.key() < r.display; b = b.Next())
                    if (cx.obs[b.key()] is QlValue x)
                        os += x.ExposedOperands(cx, gd, gc);
                if (os.Count > 0)
                {
            //                var dp = cx.GetUid();
            //                var nf = (SqlFunction)cx.Add(new SqlFunction(dp, cx, Qlx.RESTRICT, v, null, null, Qlx.NO));
            //                na += (nf.defpos, true);
                    if (gc.defpos < 0)
                        gc = (Domain)gc.Relocate(cx.GetUid());
                    var rt = gc.rowType;
                    var rs = gc.representation;
                    var gi = cx.obs[gg.sets.First()?.value() ?? -1L] as Grouping
                        ?? new Grouping(cx);
                    var ms = gi.members;
                    for (var b = os.First(); b != null; b = b.Next())
                        if (cx.obs[b.key()] is QlValue v)
                        {
                            rt += ((int)rt.Count, v.defpos);
                            rs += (v.defpos, v.domain);
                            ms += (v.defpos, (int)ms.Count);
                        }
                    gc = gc + (Domain.RowType, rt) + (Domain.Representation, rs);
                    cx.Add(gc);
                    gi += (Grouping.Members, ms);
                    gi += (Level3.Index.Keys, gc);
                    cx.Add(gi);
                    gg += (GroupSpecification.Sets, new CList<long>(gi.defpos));
                    cx.Add(gg);
                    m += (RowSet.Groupings, new CList<long>(gi.defpos));
                    m += (RowSet.Group, gg.defpos);
                    m += (RowSet.GroupCols, gc);
                }
                if (na != r.aggs)
                    m += (Domain.Aggs, na);
            }
            r = (SelectRowSet)(cx.obs[r.defpos] ?? throw new PEException("PE20100"));
            r = (SelectRowSet)r.Apply(m, cx);
 /*           for (var b = cx.undefined.First(); b != null; b = b.Next())
            {
                DBObject? qv = null;
                var ns = cx.names;
                if (cx.obs[b.key()] is DBObject uo)
                {
                    var (ls, mm) = uo.Resolve(cx, r, m, 0L);
                }
            }
            if (cx.undefined != CTree<long, long>.Empty)
                throw new DBException("42112", cx.obs[cx.undefined.First()?.key() ?? -1L]?.mem[ObInfo.Name] ?? "?"); */
            return r;
        }
        /// <summary>
		/// FromClause = 	FROM TableReference { ',' TableReference } .
        /// (before WHERE, GROUP, etc).
        /// </summary>
        /// <param name="dp">The position for the selectrowset being constructed</param>
        /// <param name="dm">the selectlist </param>
        /// <param name="ap">ambient limit in names: e.g. 0L allow all, LexLp() allow none</param>
        /// <returns>The resolved select domain and tble expression</returns>
		RowSet ParseFromClause(long dp, BTree<long, object> m)
        {
            if (tok == Qlx.FROM)
            {
                Next();
                return (RowSet)cx.Add(ParseTableReference(dp, m));
            }
            else if (cx.result is BindingRowSet bs)
                return bs;
            else
            {
                var ap = (long)(m[DBObject.Scope] ?? 0L);
                var dm = m[DBObject._Domain] as Domain ?? Domain.TableType;
                return new TrivialRowSet(cx, ap, dm);
            }
        }
        /// <summary>
		/// TableReference = TableFactor Alias | JoinedTable .
        /// </summary>
        /// <param name="st">the future selectrowset defining position</param>
        /// <param name="ap">ambient limit in names: e.g. 0L allow all, LexLp() allow none</param>
        /// <returns>and the new tble reference item</returns>
        RowSet ParseTableReference(long st, BTree<long, object> m)
        {
            RowSet a = ParseTableReferenceItem(st, m);
            cx.Add(a);
            while (Match(Qlx.COMMA, Qlx.CROSS, Qlx.NATURAL, Qlx.JOIN, Qlx.INNER, Qlx.LEFT, Qlx.RIGHT, Qlx.FULL, Qlx.ON))
            {
                var lp = LexDp();
                a = ParseJoinPart(lp, a.Apply(new BTree<long, object>(DBObject._From, lp), cx), m);
/*                if (a is JoinRowSet ja)
                {
                    var fs = (CTree<long, CTree<long, bool>>)(m[JoinRowSet.JoinFactors] ?? CTree<long, CTree<long, bool>>.Empty);
                    m += (JoinRowSet.JoinFactors, fs + ja.joinFactors);
                } */
            }
            return a;
        }
        /// <summary>
		/// TableFactor = 	Table_id [TimePeriodSpecification]
		/// | 	View_id 
		/// | 	Table_FunctionCall 
        /// |   Subquery
        /// |   ROWS '(' int [',' int] ')'
		/// | 	'(' TableReference ')'
		/// | 	TABLE '('  Value ')' 
		/// | 	UNNEST '('  Value ')'  (should allow a comma separated tree of array values)
        /// |   STATIC
        /// |   '[' docs ']' .
        /// Subquery = '(' QueryExpression ')' .
        /// </summary>
        /// <param name="st">the defining position of the selectrowset being constructed</param>
        /// <param name="ap">ambient limit in names: e.g. 0L allow all, LexLp() allow none</param>
        /// <returns>the rowset for this tble reference</returns>
		RowSet ParseTableReferenceItem(long st, BTree<long, object> m)
        {
            var dm = m[DBObject._Domain] as Domain ?? Domain.TableType;
            var ap = (long)(m[DBObject.Scope] ?? 0L);
            RowSet rf;
            var lp = LexDp();
            if (Match(Qlx.ROWS)) // Pyrrho specific
            {
                Next();
                Mustbe(Qlx.LPAREN);
                var v = ParseSqlValue(m+(DBObject._Domain,Domain.Ref));
                QlValue w = SqlNull.Value;
                if (tok == Qlx.COMMA)
                {
                    Next();
                    w = ParseSqlValue(m+(DBObject._Domain, Domain.Ref));
                }
                Mustbe(Qlx.RPAREN);
                Match(Qlx.COMMA, Qlx.CROSS, Qlx.NATURAL, Qlx.JOIN, Qlx.INNER, Qlx.LEFT, Qlx.RIGHT, Qlx.FULL);
                if (tok == Qlx.Id || (tok == Qlx.AS && lxr.ch != '/' && lxr.ch != '.')) // catref)
                {
                    if (tok == Qlx.AS)
                        Next();
                    new Ident(this);
                    Mustbe(Qlx.Id);
                }
                RowSet rs;
                if (w != SqlNull.Value)
                    rs = new LogRowColRowSet(lp, cx,
                        Domain.Int.Coerce(cx, v.Eval(cx)).ToLong() ?? -1L,
                        Domain.Int.Coerce(cx, w.Eval(cx)).ToLong() ?? -1L);
                else
                    rs = new LogRowsRowSet(lp, cx,
                        Domain.Int.Coerce(cx, v.Eval(cx)).ToLong() ?? -1L);
                cx.Add(rs);
                rf = rs;
            }
            // this syntax should allow multiple array/multiset arguments and ORDINALITY
            else if (Match(Qlx.UNNEST))
            {
                Next();
                Mustbe(Qlx.LPAREN);
                QlValue sv = ParseSqlValue(m);
                cx.Add(sv);
                if (sv.domain.elType?.kind != Qlx.ROW)
                    throw new DBException("42161", sv);
                if (sv.domain.kind == Qlx.ARRAY)
                    rf = new ArrayRowSet(cx.GetUid(), cx, sv);
                else if (sv.domain.kind == Qlx.SET)
                    rf = new SetRowSet(cx.GetUid(), cx, sv);
                else if (sv.domain.kind == Qlx.MULTISET)
                    rf = new MultisetRowSet(cx.GetUid(), cx, sv);
                else if (sv.domain.kind == Qlx.LIST)
                    rf = new ListRowSet(cx.GetUid(), cx, sv);
                else throw new DBException("42161", sv);
                Mustbe(Qlx.RPAREN);
            }
            else if (Match(Qlx.TABLE))
            {
                Next();
                var cp = LexDp();
                Mustbe(Qlx.LPAREN); // SQL2003-2 7.6 required before tble valued function
                Ident n = new(this);
                Mustbe(Qlx.Id);
                var r = CList<long>.Empty;
                Mustbe(Qlx.LPAREN);
                if (tok != Qlx.RPAREN)
                    for (; ; )
                    {
                        r += cx.Add(ParseSqlValue(BTree<long, object>.Empty)).defpos;
                        if (tok == Qlx.RPAREN)
                            break;
                        Mustbe(Qlx.COMMA);
                    }
                Next();
                Mustbe(Qlx.RPAREN); // another: see above
                var proc = cx.GetProcedure(LexDp(), n.ident, cx.db.Signature(cx, r))
                    ?? throw new DBException("42108", n.ident);
                ParseCorrelation(proc.domain);
                var ca = new SqlProcedureCall(cp, cx, proc, r);
                cx.Add(ca);
                rf = ca.RowSets(n, cx, proc.domain, n.uid, ap);
            }
            else if (Match(Qlx.LPAREN,Qlx.LBRACE)) // subquery
            {
                var mt = tok;
                Next();
                var on = cx.names;
                var sp = lxr.Rowid;
                cx.defs += (sp,cx.names);
                var sl = ParseStatements(m+(DBObject._Domain, Domain.TableType)+
                    (DBObject.Scope, LexLp()));
                rf = ((sl is NestedStatement ns && ns.LastOf(cx) is Executable ne) ? 
                     (ne.domain as RowSet)??(cx.obs[(ne as QueryStatement)?.result??-1L] as RowSet):
                    (sl.domain as RowSet)??  (cx.obs[(long)(sl.mem[QueryStatement.Result]??-1L)] as RowSet))
                    ?? throw new DBException("42000");
                cx.Add(rf);
                cx.Add(sl + (QueryStatement.Result, rf.defpos));
                cx.defs -= sp;
                cx.names = on;
                Mustbe((mt==Qlx.LPAREN)?Qlx.RPAREN:Qlx.RBRACE);
                if (tok == Qlx.Id)
                {
                    var a = lxr.val.ToString();
                    var rx = rf.defpos;
                    var ia = new Ident(a, rx);
                    if (cx.Lookup(ia).Item1 is QlValue lv
                            && (lv.domain.kind == Qlx.CONTENT || lv is SqlReview)
                            && lv.name != null
                            && rf.names.Contains(lv.name) && cx.obs[rf.names[lv.name].Item2] is QlValue uv)
                        {
                            var nv = (Domain)uv.Relocate(lv.defpos);
                            cx.Replace(lv, nv);
                            cx.Replace(uv, nv);
                        }
                    cx.Add(ia.ident, ia.lp, rf);
                    Next();
                }
                cx.names += on;
            }
            else if (Match(Qlx.STATIC))
            {
                Next();
                rf = new TrivialRowSet(cx, ap, dm);
            }
            else if (tok == Qlx.LBRACK)
                rf = new TrivialRowSet(cx, ap, dm) + (cx, RowSet.Target, ParseSqlDocArray().defpos);
            else // ordinary tble, view, OLD/NEW TABLE id, or parameter
            {
                Ident ic = new(this);
                Mustbe(Qlx.Id);
                string? a = null;
                Match(Qlx.COMMA, Qlx.CROSS, Qlx.DO, Qlx.NATURAL, Qlx.JOIN, Qlx.INNER, Qlx.LEFT, 
                    Qlx.RIGHT, Qlx.FULL,Qlx.VALUES, Qlx.ON, Qlx.FETCH);
                if (tok == Qlx.Id || (tok == Qlx.AS && lxr.ch != '/' && lxr.ch != '.')) // catref)
                {
                    if (tok == Qlx.AS)
                        Next();
                    a = lxr.val.ToString();
                    Mustbe(Qlx.Id);
                }
                var ob = (cx.GetObject(ic.ident) ?? cx.Lookup(ic).Item1);
                if (ob is null && long.TryParse(ic.ident, out var tp))
                    ob = cx._Ob(tp) as DBObject;
                if (ob is null)
                    throw new DBException("42107", ic.ToString());
                if (ob is QlValue o && (ob.domain.kind != Qlx.TABLE || o.from < 0))
                    throw new DBException("42000", ob.domain.kind);
                if (ob is RowSet f)
                {
                    rf = f;
                    ob = cx.obs[f.target] as Table;
                    for (var b = cx.undefined.First(); b != null; b = b.Next())
                        if (cx.obs[b.key()] is SqlReview sr &&
                            cx.obs[cx.defs[f.defpos]?[sr.name ?? ""].Item2 ?? -1L] is QlValue qv)
                        {
                            cx.undefined -= sr.defpos;
                            cx.Replace(sr, qv);
                            cx.NowTry();
                        }
                }
                else
                {
                    cx.DefineForward(ic.ident);
                    cx.DefineForward(a);
                    rf = _From(ic, ob, dm, Grant.Privilege.Select, ap, a);
                    cx.DefineStructures(ob as Table, rf);
                }
                if (Match(Qlx.FOR))
                {
                    var ps = ParsePeriodSpec();
                    var tb = ob as Table ?? throw new DBException("42000", "PeriodSpec");
                    rf += (cx, RowSet.Periods, rf.periods + (tb.defpos, ps));
                    long pp = (ps.periodname == "SYSTEM_TIME") ? tb.systemPS : tb.applicationPS;
                    if (pp < 0)
                        throw new DBException("42162", ps.periodname).Mix();
                    rf += (cx, RowSet.Periods, rf.periods + (tb.defpos, ps));
                }
            }
            return rf;
        }
        /// <summary>
        /// We are about to call the From constructor, which may
        /// Resolve undefined expressions in the SelectList 
        /// </summary>
        /// <param name="dp">The occurrence of this tble reference</param>
        /// <param name="ob">The table or view referenced</param>
        /// <param name="q">The expected valueType for the enclosing query</param>
        /// <returns></returns>
        RowSet _From(Ident ic, DBObject ob, Domain dm, Grant.Privilege pr, long ap, string? a = null)
        {
            var dp = ic.uid;
            if (ob is Table ot && cx.graphType is TGraphType gt && !gt.elementTypes.Contains(ot.NameFor(cx)))
                return new EmptyRowSet(dp, cx, ot);
            if (ob != null)
            {
                if (ob is View ov)
                {
                    RowSet? ur = (cx._Ob((ov as RestView)?.usingTable ?? -1L) is not Table ut) ? 
                        null : _From(new Ident(ut.NameFor(cx), cx.GetUid()), ut,
                        dm, Grant.AllPrivileges, ap);
                    ob = ov.Instance(dp, cx, ur);
                }
                ob._Add(cx);
            }
            if (ob == null)
                throw new PEException("PE2003");
            var ff = ob.RowSets(ic, cx, dm, ic.uid, ap, pr, a);
            cx.Add(ff.names);
            for (var b = cx.undefined.First(); b != null; b = b.Next())
            {
                if (b.key() is long k && cx.obs[k] is DBObject uo)
                {
                    if (uo is SqlMethodCall um)
                    {
                        if (um.name == "SPECIFICTYPE" && cx.obs[um.var] is DBObject ov
                            && ff.alias == ov.name)
                        {
                            cx.Add(new SqlFunction(0, k, cx, Qlx.SPECIFICTYPE, null, null, null, Qlx.NO)
                                + (DBObject._From,ff.defpos));
                            cx.undefined -= k;
                        }
                        else if (um.procdefpos < 0
                        && cx.obs[um.var] is QlValue su && su.domain is UDType ut
                        && ut.infos[cx.role.defpos] is ObInfo ui && um.name != null
                        && ui.methodInfos[um.name] is CTree<CList<Domain>, long> st)
                        {
                            var dl = CList<Domain>.Empty;
                            for (var c = um.parms.First(); c != null; c = c.Next())
                                if (c.value() is long q && cx.obs[q] is QlValue av)
                                    dl += av.domain;
                            for (var c = st.First(); c != null; c = c.Next())
                                if (c.key().Length == dl.Length)
                                {
                                    var db = dl.First();
                                    for (var d = c.key().First(); d != null && db != null;
                                        d = d.Next(), db = db.Next())
                                        if (!db.value().CanTakeValueOf(d.value()))
                                            goto next;
                                    if (c.value() is long m && cx._Ob(m) is Method me)
                                    {
                                        cx.undefined -= k;
                                        var nm = um + (SqlCall.ProcDefPos, me.defpos);
                                        cx.Add(nm);
                                        cx.Replace(um, nm);
                                        cx.NowTry();
                                        break;
                                    }
                                next:;
                                }
                        }
                    }
                }
            }
            return (RowSet)(cx.obs[ff.defpos] ?? throw new PEException("PE20720"));
        }
        /// <summary>
        /// TimePeriodSpec = 
        ///    |    AS OF TypedValue
        ///    |    BETWEEN(ASYMMETRIC|SYMMETRIC)  TypedValue AND TypedValue
        ///    |    FROM TypedValue TO TypedValue .
        /// </summary>
        /// <returns>The periodSpec</returns>
        PeriodSpec ParsePeriodSpec()
        {
            string pn = "SYSTEM_TIME";
            Qlx kn;
            QlValue? t1 = null, t2 = null;
            Next();
            if (tok == Qlx.Id)
                pn = lxr.val.ToString();
            Mustbe(Qlx.SYSTEM_TIME, Qlx.Id);
            kn = tok;
            var m = BTree<long, object>.Empty;
            switch (tok)
            {
                case Qlx.AS:
                    Next();
                    Mustbe(Qlx.OF);
                    t1 = ParseSqlValue(m+(DBObject._Domain, Domain.UnionDate));
                    break;
                case Qlx.BETWEEN:
                    Next();
                    kn = Qlx.ASYMMETRIC;
                    if (Match(Qlx.ASYMMETRIC))
                        Next();
                    else if (Match(Qlx.SYMMETRIC))
                    {
                        Next();
                        kn = Qlx.SYMMETRIC;
                    }
                    t1 = ParseSqlValueTerm(m+(DBObject._Domain, Domain.UnionDate));
                    Mustbe(Qlx.AND);
                    t2 = ParseSqlValue(m+(DBObject._Domain, Domain.UnionDate));
                    break;
                case Qlx.FROM:
                    Next();
                    t1 = ParseSqlValue(m+(DBObject._Domain, Domain.UnionDate));
                    Mustbe(Qlx.TO);
                    t2 = ParseSqlValue(m+(DBObject._Domain, Domain.UnionDate));
                    break;
                default:
                    kn = Qlx.NO;
                    break;
            }
            return new PeriodSpec(pn, kn, t1, t2);
        }
        /// <summary>
        /// Alias = 		[[AS] id [ Cols ]] .
        /// Creates a new ObInfo for the derived tble.
        /// </summary>
        /// <returns>The correlation info</returns>
		ObInfo? ParseCorrelation(Domain xp)
        {
            if (tok == Qlx.Id || (tok == Qlx.AS && lxr.ch != '/' && lxr.ch != '.')) // catref)
            {
                if (tok == Qlx.AS)
                    Next();
                var cs = CTree<int,long>.Empty;
                var rs = CTree<long, Domain>.Empty;
                var tablealias = new Ident(this);
                Mustbe(Qlx.Id);
                if (tok == Qlx.LPAREN)
                {
                    Next();
                    var ids = ParseIDList();
                    if (ids.Length != xp.Length)
                        throw new DBException("22000", xp);
                    var ib = ids.First();
                    for (var b = xp.rowType.First(); ib != null && b != null; b = b.Next(), ib = ib.Next())
                        if (b.value() is long oc)
                        {
                            var cp = ib.value().uid;
                            var cd = xp.representation[oc] ?? throw new PEException("PE47169");
                            cs += ((int)cs.Count, cp);
                            rs += (cp, cd);
                        }
                    xp = (cs==CTree<int,long>.Empty)?Domain.TableType:new Domain(cx.GetUid(), cx, Qlx.TABLE, rs, cs);
                    cx.Add(xp);
                    return new ObInfo(tablealias.ident, Grant.Privilege.Execute);
                }
                else
                    return new ObInfo(tablealias.ident, Grant.Privilege.Execute);
            }
            return null;
        }
        /// <summary>
		/// JoinType = 	INNER | ( LEFT | RIGHT | FULL ) [OUTER] .
        /// </summary>
        /// <param name="v">The JoinPart being parsed</param>
		Qlx ParseJoinType()
        {
            Qlx r = Qlx.INNER;
            if (Match(Qlx.INNER))
                Next();
            else if (Match(Qlx.LEFT,Qlx.RIGHT,Qlx.FULL))
            {
                r = tok;
                Next();
            }
            if (r != Qlx.INNER && Match(Qlx.OUTER))
                Next();
            return r;
        }
        /// <summary>
		/// JoinedTable = 	TableReference CROSS JOIN TableFactor 
		/// 	|	TableReference NATURAL [JoinType] JOIN TableFactor
		/// 	|	TableReference [JoinType] JOIN TableReference ON QlValue .
        /// </summary>
        /// <param name="q">The eexpected domain q</param>
        /// <param name="fi">The RowSet so far</param>
        /// <param name="ap">ambient limit in names: e.g. 0L allow all, LexLp() allow none</param>
        /// <returns>the updated query</returns>
        RowSet ParseJoinPart(long dp, RowSet fi, BTree<long, object> m)
        {
            var left = fi;
            Qlx jkind;
            RowSet right;
            var jm = BTree<long, object>.Empty;
            if (m[RowSet._Operands] is CTree<long, bool> os)
                jm += (RowSet._Operands, os);
            if (Match(Qlx.COMMA))
            {
                jkind = Qlx.CROSS;
                Next();
                right = ParseTableReferenceItem(dp, m);
            }
            else if (Match(Qlx.CROSS))
            {
                jkind = Qlx.CROSS;
                Next();
                Mustbe(Qlx.JOIN);
                right = ParseTableReferenceItem(dp, m);
            }
            else if (Match(Qlx.NATURAL))
            {
                jm += (JoinRowSet.Natural, tok);
                Next();
                jkind = ParseJoinType();
                Mustbe(Qlx.JOIN);
                right = ParseTableReferenceItem(dp, m);
            }
            else
            {
                jkind = ParseJoinType();
                Mustbe(Qlx.JOIN);
                right = ParseTableReferenceItem(dp, m);
                if (tok == Qlx.USING)
                {
                    jm += (JoinRowSet.Natural, tok);
                    Next();
                    var ns = ParseIDList();
                    var cs =CTree<long,long>.Empty;
                    for (var b = ns.First(); b != null; b = b.Next())
                    {
                        var lo = (left.alias is not null) ? cx.Lookup(left.alias) : cx.Lookup(left.name ?? "");
                        var ro = (right.alias is not null) ? cx.Lookup(right.alias) : cx.Lookup(right.name ?? "");
                        if (ro is not null && lo is not null)
                            cs += (ro.defpos, lo.defpos);
                    }
      //              jm += (JoinRowSet.JoinUsing, cs);
                }
                else
                {
                    Mustbe(Qlx.ON);
                    var oc = ParseSqlValue(m+(DBObject._Domain,Domain.Bool)).Disjoin(cx);
                    var on =CTree<long,long>.Empty;
                    var wh = CTree<long, bool>.Empty;
                    left = (RowSet)(cx.obs[left.defpos] ?? throw new PEException("PE2005"));
                    right = (RowSet)(cx.obs[right.defpos] ?? throw new PEException("PE2006"));
                    var ls = CList<QlValue>.Empty;
                    var rs = CList<QlValue>.Empty;
                    var lm = cx.Map(left.rowType);
                    var rm = cx.Map(right.rowType);
       //             var jf = (CTree<long, CTree<long, bool>>)(m[JoinRowSet.JoinFactors] ?? CTree<long, CTree<long, bool>>.Empty);
                    for (var b = oc.First(); b != null; b = b.Next())
                    {
                        if (cx.obs[b.key()] is not SqlValueExpr se || se.domain.kind != Qlx.BOOLEAN)
                            throw new DBException("42151");
                        var lf = se.left;
                        var rg = se.right;
                        if (cx.obs[lf] is QlValue sl && cx.obs[rg] is QlValue sr && se.op == Qlx.EQL)
                        {
                            var rev = !lm.Contains(lf);
                            if (rev)
                            {
                        //        if ((!rm.Contains(lf))
                        //            || (!lm.Contains(rg)))
                        //            throw new DBException("42151");
                                oc += (cx.Add(new SqlValueExpr(se.defpos, cx, Qlx.EQL,
                                    sr, sl, Qlx.NO)).defpos, true);
                                ls += sr;
                                rs += sl;
                                on += (rg, lf);
                            }
                            else
                            {
                        //        if (!rm.Contains(rg))
                        //            throw new DBException("42151");
                                ls += sl;
                                rs += sr;
                                on += (lf, rg);
                            }
                        }
                        else
                        {
                            oc -= se.defpos;
                            wh += (se.defpos, true);
                        }
                    }
                    if (oc != CTree<long, bool>.Empty)
                        jm += (JoinRowSet.JoinCond, oc);
                    if (on !=CTree<long,long>.Empty)
                        jm += (JoinRowSet.OnCond, on);
                    if (wh != CTree<long, bool>.Empty)
                        jm += (RowSet._Where, wh);
                }
            }
            left = (RowSet)(cx.obs[left.defpos] ?? throw new PEException("PE207030"));
            right = (RowSet)(cx.obs[right.defpos] ?? throw new PEException("PE207031"));
            var r = new JoinRowSet(dp, cx, left, jkind, right, LexLp(), jm);
            return (JoinRowSet)cx.Add(r);
        }
        /// <summary>
		/// GroupByClause = GROUP BY [DISTINCT|ALL] GroupingElement { ',' GroupingElement } .
        /// GroupingElement = GroupingSet | (ROLLUP|CUBE) '('GroupingSet {',' GroupingSet} ')'  
        ///     | GroupSetsSpec | '('')' .
        /// GroupingSet = Col | '(' Col {',' Col } ')' .
        /// GroupingSetsSpec = GROUPING SETS '(' GroupingElement { ',' GroupingElement } ')' .
        /// </summary>
        /// <returns>The GroupSpecification</returns>
        GroupSpecification? ParseGroupClause(RowSet rs)
        {
            if (tok != Qlx.GROUP)
                return null;
            Next();
            var lp = LexDp();
            Mustbe(Qlx.BY);
            bool d = false;
            if (tok == Qlx.ALL)
                Next();
            else if (tok == Qlx.DISTINCT)
            {
                Next();
                d = true;
            }
            bool simple = true;
            GroupSpecification r = new(lp, cx, BTree<long, object>.Empty
                + (GroupSpecification.DistinctGp, d));
            r = ParseGroupingElement(r, rs, ref simple);
            while (tok == Qlx.COMMA)
            {
                Next();
                r = ParseGroupingElement(r, rs, ref simple);
            }
            // simplify: see SQL2003-02 7.9 SR 10 .
            if (simple && r.sets.Count > 1)
            {
                var ms = CTree<long, int>.Empty;
                var i = 0;
                for (var g = r.sets.First(); g != null; g = g.Next())
                    if (g.value() is long gp)
                        for (var h = ((Grouping?)cx.obs[gp])?.members.First(); h != null; h = h.Next())
                            ms += (h.key(), i++);
                var gn = new Grouping(cx, new BTree<long, object>(Grouping.Members, ms));
                cx.Add(gn);
                r += (GroupSpecification.Sets, new CList<long>(gn.defpos));
            }
            return (GroupSpecification)cx.Add(r);
        }
        /// <summary>
        /// A grouping element
        /// </summary>
        /// <param name="g">the group specification</param>
        /// <param name="simple">whether it is simple</param>
        /// <returns>whether it is simple</returns>
        GroupSpecification ParseGroupingElement(GroupSpecification g, RowSet rs, ref bool simple)
        {
            if (Match(Qlx.Id))
            {
                var c = ParseSqlValue(BTree<long,object>.Empty);
                for (var b = rs.rowType.First(); b != null; b = b.Next())
                    if (cx.obs[b.value()] is QlValue sb && sb._MatchExpr(cx, c, rs))
                        c = sb;
                var ls = new Grouping(cx, BTree<long, object>.Empty + (Grouping.Members,
                    new CTree<long, int>(c.defpos, 0)));
                cx.Add(ls);
                g += (cx, GroupSpecification.Sets, g.sets + ls.defpos);
                simple = true;
                return (GroupSpecification)cx.Add(g);
            }
            simple = false;
            if (Match(Qlx.LPAREN))
            {
                var lp = LexDp();
                Next();
                if (tok == Qlx.RPAREN)
                {
                    Next();
                    g += (cx, GroupSpecification.Sets, g.sets + cx.Add(new Grouping(cx)).defpos);
                    return (GroupSpecification)cx.Add(g);
                }
                g += (cx, GroupSpecification.Sets, g.sets + cx.Add(ParseGroupingSet()).defpos);
                return (GroupSpecification)cx.Add(g);
            }
#if OLAP
            if (Match(Sqlx.GROUPING))
            {
#else
            Mustbe(Qlx.GROUPING);
#endif
            Next();
            Mustbe(Qlx.SETS);
            Mustbe(Qlx.LPAREN);
            g = ParseGroupingElement(g, rs, ref simple);
            while (tok == Qlx.COMMA)
            {
                Next();
                g = ParseGroupingElement(g, rs, ref simple);
            }
            Mustbe(Qlx.RPAREN);
#if OLAP
        }
            var rc = tok;
            Mustbe(Sqlx.ROLLUP, Sqlx.CUBE);
            Mustbe(Sqlx.LPAREN);
            g += (GroupSpecification.Sets,g.sets + ParseGroupingSet(rc));
            while (Match(Sqlx.COMMA))
            {
                Next();
                g +=(GroupSpecification.Sets,g.sets + ParseGroupingSet(rc));
            }
#endif
            return (GroupSpecification)cx.Add(g);
        }
        /// <summary>
        /// a grouping set
        /// </summary>
        /// <returns>the grouping</returns>
        Grouping ParseGroupingSet()
        {
            var cn = ParseIdent();
            var u = cx.names[cn.ident].Item2;
            var t = new Grouping(cx, BTree<long, object>.Empty
                + (Grouping.Members, new CTree<long, int>(u, 0)));
            var i = 1;
            while (Match(Qlx.COMMA))
            {
                Next();
                cn = ParseIdent();
                u = cx.names[cn.ident].Item2;
                t += (Grouping.Members, t.members + (u, i++));
            }
            Mustbe(Qlx.RPAREN);
            return (Grouping)cx.Add(t);
        }
        /// <summary>
		/// HavingClause = HAVING BooleanExpr .
        /// </summary>
        /// <returns>The QlValue (Boolean expression)</returns>
		CTree<long, bool> ParseHavingClause(BTree<long,object> m)
        {
            var dm = m[DBObject._Domain] as Domain ?? throw new PEException("PE20871");
            var r = CTree<long, bool>.Empty;
            if (tok != Qlx.HAVING)
                return r;
            Next();
            r = ParseSqlValueDisjunct(m+(DBObject._Domain, Domain.Bool)+(DBObject.HavingDom,dm));
            if (tok != Qlx.OR)
                return r;
            var left = Disjoin(r);
            while (tok == Qlx.OR)
            {
                var lp = LexDp();
                Next();
                left = (QlValue)cx.Add(new SqlValueExpr(lp, cx, Qlx.OR, left,
                    Disjoin(ParseSqlValueDisjunct(m+(DBObject._Domain, Domain.Bool)+(DBObject.HavingDom, dm))), Qlx.NO));
            }
            r += (left.defpos, true);
            //      lxr.context.cur.Needs(left.alias ?? left.name, RowSet.Need.condition);
            return r;
        }
        /// <summary>
		/// WhereClause = WHERE BooleanExpr .
        /// </summary>
        /// <returns>The QlValue (Boolean expression)</returns>
		CTree<long, bool>? ParseWhereClause(BTree<long,object> m)
        {
            if (!Match(Qlx.WHERE))
                return null;
            Next();
            return _ParseWhereClause(m);
        }
        CTree<long, bool>? _ParseWhereClause(BTree<long, object> m)
        { 
            cx.done = ObTree.Empty;
            var ro = cx.result;
            var ap = (long)(m[DBObject.Scope] ?? -1L);
            var left = ParseSqlValue(m+(DBObject._Domain, Domain.Bool)+(DBObject._From, ap));
            if (ap >= 0)
                cx.result = ro;
            return cx.FixTlb(Disjoin(left.defpos)); 
        }
        /// <summary>
        /// An SQL insert statement
        /// </summary>
        /// <param name="cx">the context</param>
        /// <param name="sql">the ql</param>
        /// <returns>the SqlInsert</returns>
        internal void ParseSqlInsert(string sql)
        {
            lxr = new Lexer(cx, sql);
            tok = lxr.tok;
            if (LexDp() > Transaction.TransPos)  // if sce is uncommitted, we need to make space above nextIid
                cx.db += (Database.NextId, cx.db.nextId + sql.Length);
            ParseSqlInsert(BTree<long,object>.Empty);
        }
        /// <summary>
		/// Insert = INSERT INTO Table_id [ Cols ]  TypedValue [Classification]
        ///        |  INSERT Graph.
        /// </summary>
        /// <returns>the executable</returns>
        Executable ParseSqlInsert(BTree<long,object> m)
        {
            var lp = LexDp();
            var ap = LexLp();
            Next();
            if (Match(Qlx.INTO))
                Next();
            else return (Executable)cx.Add(ParseInsertGraph());
            Ident ic = new(this);
            //  cx.IncSD(ic);
            var on = cx.names;
            cx.defs += (lp, cx.names);
            cx.names = cx.anames;
            var fm = ParseTableReference(ic.uid, m + (DBObject._Domain, Domain.TableType)
                +(DBObject.Scope, LexLp()));
            cx.Add(fm);
            if (fm is not TableRowSet && !cx.names.Contains(ic.ident))
                cx.Add(ic.ident, ap, fm);
            Domain? cs = null; // the keymap list, which may be different from the TableRowSet fm
            QlValue? sv = null;            
            if (tok==Qlx.LBRACE) // a document: if so, identify keymap from the doc
            {
                var sd = ParseSqlValueItem(m + (DBObject._Domain, fm)) as SqlRow ??
                    throw new DBException("42161", Qlx.DOCUMENT);
                cs = new Domain(cx.GetUid(), fm.mem + (Domain.RowType, sd.rowType));
                cx.Add(sd);
                sv = (QlValue)cx.Add(new SqlRowArray(cx.GetUid(),cx,cs,new CList<long>(sd.defpos)));
            }
            // Ambiguous syntax here: (Cols) or (Subquery) or other possibilities
            else if (tok == Qlx.LPAREN)
            {
                if (ParseColsList(fm) is Domain cd)
                {
                    fm = (RowSet)fm.New(cx.GetUid(), fm.mem + (Domain.Representation, cd.representation)
                        + (Domain.RowType, cd.rowType) + (Domain.Display, cd.Length));
                    cx.Add(fm);
                    cs = cd;
                }
                else
                    tok = lxr.PushBack(Qlx.LPAREN);
            }
            cs ??= (fm.Length==0)?Domain.Row:new Domain(cx.GetUid(), cx, Qlx.ROW, fm.representation, fm.rowType, fm.Length);
            var vp = cx.GetUid();
            if (Match(Qlx.DEFAULT))
            {
                Next();
                Mustbe(Qlx.VALUES);
                sv = SqlNull.Value;
            }
            else
                // care: we might have e.g. a subquery here
                sv ??= ParseSqlValue(m+(DBObject._Domain,fm));
            if (sv is SqlRow) // tolerate a single value without the VALUES keyword
                sv = new SqlRowArray(vp, cx, sv.domain, new CList<long>(sv.defpos));
            var sce = sv.RowSetFor(ap, vp, cx, fm.rowType, fm.representation) + (cx, RowSet.RSTargets, fm.rsTargets);
            cx._Add(sce);
            SqlInsert s = new(lp, fm, sce.defpos, cs);
            cx.Add(s);
            cx.result = cx.obs[s.defpos] as RowSet;
            if (Match(Qlx.SECURITY))
            {
                Next();
                if (cx.db.user?.defpos != cx.db.owner)
                    throw new DBException("42105").Add(Qlx.OWNER);
                s += (DBObject.Classification, MustBeLevel());
            }
            // cx.DecSD();
            cx.defs -= lp;
            cx.names += on;
            if (cx.parse==ExecuteStatus.Http && cx.db is Transaction tr)
                cx = tr.Execute(s, cx);
            cx.exec = s;
            return (SqlInsert)cx.Add(s);
        }
        /// <summary>
		/// Delete = DELETE Node_Value | FROM Table_id [ WhereClause] .
        /// </summary>
        /// <returns>the executable</returns>
		Executable ParseSqlDelete(BTree<long,object> m)
        {
            var lp = LexDp();
            var ap = LexLp();
            var cc = Match(Qlx.DETACH)?PIndex.ConstraintType.CascadeDelete:PIndex.ConstraintType.NoType;
            if (Match(Qlx.DETACH, Qlx.NODETACH))
                Next();
            Mustbe(Qlx.DELETE);
            if (!Match(Qlx.WITH, Qlx.FROM))
            {
                var de = DeleteNode(cc!=0);
                if (!Match(Qlx.COMMA))
                    return de;
                var ds = new CList<long>(de.defpos);
                while (Match(Qlx.COMMA))
                {
                    Next();
                    ds += DeleteNode(cc!=0).defpos;
                }
                return (Executable)cx.Add(new NestedStatement(cx.GetUid(),
                    new BTree<long, object>(NestedStatement.Stms, ds)));
            }
            Mustbe(Qlx.FROM);
            Ident ic = new(this);
            // cx.IncSD(ic);
            var on = cx.names;
            cx.defs += (lp, cx.names);
            cx.names = cx.anames;
            Mustbe(Qlx.Id);
            if (tok == Qlx.AS && lxr.ch != '/' && lxr.ch != '.') // catref)
                Next();
            if (tok == Qlx.Id)
            {
                new Ident(this);
                Next();
            }
            var ob = cx.GetObject(ic.ident) ?? cx.Lookup(ic).Item1;
            if (ob is null && long.TryParse(ic.ident, out var tp))
                ob = cx._Ob(tp) as DBObject;
            if (ob == null)
                throw new DBException("42107", ic.ident);
            var f = (RowSet)cx.Add(_From(ic, ob, ob as Domain ?? Domain.Null, Grant.Privilege.Delete, 0L));
            QuerySearch qs = new(lp, f);
            cx.Add(ic.ident, ap, f);
            cx.GetUid();
            cx.Add(qs);
            var rs = (RowSet?)cx.obs[qs.source] ?? throw new PEException("PE2006");
            if (ParseWhereClause(m+(DBObject._Domain,rs)) is CTree<long, bool> wh)
            {
                rs = (RowSet?)cx.obs[rs.defpos] ?? throw new PEException("PE2007");
                rs = rs.Apply(RowSet.E + (RowSet._Where, rs.where + wh), cx);
            }
            if (Match(Qlx.RESTRICT,Qlx.CASCADE))
            {
                cc |= (tok == Qlx.RESTRICT) ? PIndex.ConstraintType.RestrictDelete : PIndex.ConstraintType.CascadeDelete;
                Next();
            }
            if (cc != PIndex.ConstraintType.NoType)
                qs += (QuerySearch.Action, cc);
            cx._Add(rs);
            cx.result = rs;
            if (tok != Qlx.EOF)
                throw new DBException("42000", tok);
            // cx.DecSD();
            cx.defs -= lp;
            cx.names += on;
            if (cx.parse==ExecuteStatus.Http)
                cx = ((Transaction)cx.db).Execute(qs, cx);
            cx.exec = qs;
            return (Executable)cx.Add(qs);
        }
        Executable DeleteNode(bool detach)
        {
            var n = lxr.val;
            Mustbe(Qlx.Id);
            return (Executable)cx.Add(new DeleteNode(cx.GetUid(),
                    cx.obs[cx.names[n.ToString()].Item2] as QlValue
                    ?? throw new DBException("42161", "Node or edgde"),detach));
        }
        /// <summary>
        /// the update statement
        /// </summary>
        /// <param name="cx">the context</param>
        /// <param name="sql">the ql</param>
        /// <returns>the updatesearch</returns>
        internal Context ParseSqlUpdate(Context cx, string sql)
        {
            lxr = new Lexer(cx, sql);
            tok = lxr.tok;
            if (LexDp() > Transaction.TransPos)  // if sce is uncommitted, we need to make space above nextIid
                cx.db += (Database.NextId, cx.db.nextId + sql.Length);
            return ParseSqlUpdate(BTree<long,object>.Empty).Item1;
        }
        /// <summary>
		/// Update = UPDATE [XMLOption] Table_id Assignment [WhereClause] .
        /// </summary>
        /// <returns>The UpdateSearch</returns>
		(Context, Executable) ParseSqlUpdate(BTree<long,object>m)
        {
            var st = LexDp();
            Next();
            Ident ic = new(this);
            var on = cx.names;
            Mustbe(Qlx.Id);
            Mustbe(Qlx.SET);
            var ob = (cx.GetObject(ic.ident) as Domain ?? cx.Lookup(ic).Item1 as Domain) ?? throw new DBException("42107", ic.ident);
            var f = (RowSet)cx.Add(_From(ic, ob, ob, Grant.Privilege.Update, st));
            cx.defs += (ic.uid, f.names);
            cx.Add(f.names);
            UpdateSearch us = new(st, f);
            cx.Add(us);
            var ua = ParseAssignments(m);
            var rs = (RowSet)(cx.obs[us.source] ?? throw new DBException("PE2009"));
            rs = rs.Apply(new BTree<long, object>(RowSet.Assig, ua), cx);
            if (ParseWhereClause(m+(DBObject._Domain,rs)) is CTree<long, bool> wh)
            {
                rs = (RowSet)(cx.obs[rs.defpos] ?? throw new DBException("PE2010"));
                rs = rs.Apply(new BTree<long, object>(RowSet._Where, wh), cx);
            }
            if (Match(Qlx.ON))
            {
                var ct = ParseReferentialAction(PIndex.ConstraintType.NoType);
                us += (QuerySearch.Action, ct);
            }
            cx.result = rs;
            if (cx.parse == ExecuteStatus.Http && cx.db is Transaction tr)
                cx = tr.Execute(us, cx);
            us = (UpdateSearch)cx.Add(us);
            cx.exec = us;
            // cx.DecSD();
            cx.defs -= st;
            cx.names += on;
            return (cx, us);
        }
        internal CTree<UpdateAssignment, bool> ParseAssignments(string sql)
        {
            lxr = new Lexer(cx, sql);
            tok = lxr.tok;
            return ParseAssignments(BTree<long,object>.Empty);
        }
        /// <summary>
        /// Assignment = 	SET Target '='  TypedValue { ',' Target '='  TypedValue }
        /// </summary>
        /// <returns>the tree of assignments</returns>
		CTree<UpdateAssignment, bool> ParseAssignments(BTree<long,object> m)
        {
            var r = CTree<UpdateAssignment, bool>.Empty + (ParseUpdateAssignment(m), true);
            while (tok == Qlx.COMMA)
            {
                Next();
                r += (ParseUpdateAssignment(m), true);
            }
            return r;
        }
        /// <summary>
        /// Target '='  TypedValue
        /// </summary>
        /// <returns>An updateAssignmentStatement</returns>
		UpdateAssignment ParseUpdateAssignment(BTree<long,object> m)
        {
            QlValue vbl;
            QlValue val;
            Match(Qlx.SECURITY);
            if (tok == Qlx.SECURITY)
            {
                if (cx.db.user?.defpos != cx.db.owner)
                    throw new DBException("42105").Add(Qlx.OWNER);
                vbl = (QlValue)cx.Add(new SqlSecurity(LexDp(), cx));
                Next();
            }
            else vbl = ParseVarOrColumn(m+(DBObject.Scope,LexDp()));
            Mustbe(Qlx.EQL);
            val = ParseSqlValue(m+(DBObject._Domain,vbl.domain));
            return new UpdateAssignment(vbl.defpos, val.defpos);
        }
        /// <summary>
        /// Parse an SQL Value
        /// </summary>
        /// <param name="s">The string to parse</param>
        /// <param name="t">the expected object type if any</param>
        /// <returns>the QlValue</returns>
        internal QlValue ParseSqlValue(string s, BTree<long, object> m)
        {
            lxr = new Lexer(cx, s);
            tok = lxr.tok;
            return ParseSqlValue(m);
        }
        internal QlValue ParseSqlValue(Ident ic, BTree<long, object> m)
        {
            lxr = new Lexer(cx, ic.ident, ic.uid);
            tok = lxr.tok;
            return ParseSqlValue(m);
        }
        internal QlValue ParseSqlValue(BTree<long, object> m)
        {
            var xp = m[DBObject._Domain] as Domain ?? Domain.Content;
            if (Match(Qlx.MATCH))
                return (QlValue)cx.Add(new QlMatchValue(cx,ParseMatchStatement(m),xp));
            if (Match(Qlx.PERIOD))
            {
                Next();
                Mustbe(Qlx.LPAREN);
                var op1 = ParseSqlValue(m+(DBObject._Domain,Domain.UnionDate));
                Mustbe(Qlx.COMMA);
                var op2 = ParseSqlValue(m+(DBObject._Domain, Domain.UnionDate));
                Mustbe(Qlx.RPAREN);
                var r = new SqlValueExpr(LexDp(), cx, Qlx.PERIOD, op1, op2, Qlx.NO);
                return (QlValue)cx.Add(r);
            }
            QlValue left;
            if (xp.kind == Qlx.BOOLEAN || xp.kind == Qlx.CONTENT)
            {
                var mm = m + (DBObject._Domain, Domain.Content);
                left = Disjoin(ParseSqlValueDisjunct(mm));
                while (left.domain.kind == Qlx.BOOLEAN && tok == Qlx.OR)
                {
                    mm += (DBObject._Domain, left.domain);
                    var lp = LexDp();
                    Next();
                    left = new SqlValueExpr(lp, cx, Qlx.OR, left,
                        Disjoin(ParseSqlValueDisjunct(m)), Qlx.NO);
                }
            }
            else if (xp.kind == Qlx.DOCUMENT && Match(Qlx.LBRACE))
            {
                var oj = lxr.json;
                var oc = lxr.caseSensitive;
                lxr.tok = Qlx.Null;
                lxr.PushBack(lxr.prevtok);
                lxr.pos = lxr.prevPos;
                lxr.json = true;
                lxr.caseSensitive = true;
                lxr.ch = '{';
                Next();
                left = new SqlLiteral(cx.GetUid(), lxr.val);
                lxr.caseSensitive = oc;
                lxr.json = oj;
                Mustbe(Qlx.DOCUMENT);
            }
            else if (xp.kind == Qlx.DOCARRAY && Match(Qlx.LBRACK))
            {
                lxr.json = true;
                Next();
                left = new SqlLiteral(cx.GetUid(), lxr.val);
            }
            else if (xp.kind == Qlx.TABLE || xp.kind == Qlx.VIEW)
            {
                if (Match(Qlx.TABLE))
                    Next();
                left = ParseSqlTableValue(m);
                while (Match(Qlx.UNION, Qlx.EXCEPT, Qlx.INTERSECT))
                {
                    var lp = LexDp();
                    var op = tok;
                    var md = Qlx.NO;
                    Next();
                    if ((op == Qlx.UNION || op == Qlx.EXCEPT)
                        && Match(Qlx.ALL, Qlx.DISTINCT))
                    {
                        md = tok;
                        Next();
                    }
                    var right = ParseSqlTableValue(m);
                    left = new SqlValueExpr(lp, cx, op, left, right, md);
                }
            }
            else if (xp.kind == Qlx.TYPE && Match(Qlx.LPAREN))
            {
                Next();
                if (Match(Qlx.SELECT))
                {
                    var cs = ParseSelectStatement(m);
                    left = new QlValueQuery(cx.GetUid(), cx,
                        (RowSet)(cx.obs[cs.result] ?? throw new DBException("PE2011")),
                        xp, cs.defpos);
                }
                else
                    left = ParseSqlValue(m);
                Mustbe(Qlx.RPAREN);
            }
            else if (xp.kind == Qlx.REF && cx.conn.refIdsToPos)
            {
                if (cx.db.objects[xp.elType?.defpos ?? -1L] is not Table et)
                    throw new DBException("42107", xp);
                long tp = Match(Qlx.CHARLITERAL) ? long.Parse(lxr.val.ToString()) : lxr.val.ToLong() ?? -1L;
                TypedValue tf = TNull.Value;
                if (m[RowSet.Target] is long fp && cx.db.objects[fp] is Table ft
                    && m[DBObject.Defpos] is long p
                    && cx.obs[p] is QlInstance qi
                    && ft.infos[cx.role.defpos] is ObInfo fi
                    && fi.metadata[Qlx.REFERENCES] is TSet ts)
                    for (var b = ts.First(); b != null; b = b.Next())
                        if (b.Value() is TConnector bc && bc.cp == qi.sPos
                        && bc.rd is Table bt
                        && bt.EqualOrStrongSubtypeOf(et))
                        {
                            et = bt;
                            break;
                        }
                if (et.FindPrimaryIndex(cx) is Level3.Index px && cx.db.objects[et.defpos] is Table ee)
                { // warning: if you leave lxr.val as TChar as use it directly you get a surprise: we must new TInt(tp) instead
                    if (ee.tableRows[px.rows?.Get(new CList<TypedValue>(new TInt(tp)), 0) ?? -1L] is TableRow tr)
                        tf = new TRef(tr.defpos, Table.FindOrCreateRefDomain(cx, et));
                }
                else
                    tf = new TRef(tp, Table.FindOrCreateRefDomain(cx, xp));
                Next();
                left = (SqlLiteral)cx.Add(new SqlLiteral(LexDp(), tf, xp));
            }
            else
                left = ParseSqlValueExpression(m);
            return ((QlValue)cx.Add(left));
        }
        QlValue ParseSqlTableValue(BTree<long, object> m)
        {
            var ax = cx.anames;
            (cx.names, cx.anames) = (cx.anames, cx.names);
            var xp = (m[DBObject._Domain] as Domain) ?? Domain.TableType;
            if (xp.kind!=Qlx.TABLE)
                m += (DBObject._Domain,Domain.TableType);
            if (tok == Qlx.LPAREN)
            {
                Next();
                if (Match(Qlx.SELECT, Qlx.MATCH))
                {
                    var es = ParseStatement(m);
                    Mustbe(Qlx.RPAREN);
                    var dr = cx.result as RowSet ?? throw new DBException("42000");
                    cx.names = cx.anames + cx.names;
                    cx.anames = ax;
                    return (QlValue)cx.Add(new QlValueQuery(cx.GetUid(), cx, dr, xp,
                        es.defpos));
                }
            }
            if (Match(Qlx.SELECT))
            {
                var cs = ParseSelectStatement(m);
                cx.names = cx.anames + cx.names;
                cx.anames = ax;
                return (QlValue)cx.Add(new QlValueQuery(cx.GetUid(), cx,
                    (RowSet)(cx.obs[cs.result] ?? throw new DBException("PE2013")), 
                    cs.domain, cs.defpos));
            }
            if (Match(Qlx.VALUES))
            {
                var lp = LexDp();
                Next();
                var v = ParseSqlValueList(m);
                cx.names = cx.anames + cx.names;
                cx.anames = ax;
                return (QlValue)cx.Add(new SqlRowArray(lp, cx, xp, v));
            }
            if (Match(Qlx.TABLE))
                Next();
            cx.names = cx.anames + cx.names;
            cx.anames = ax;
            return ParseSqlValueItem(m);
        }
        CTree<long,bool> Disjoin(long e) 
        {
            if (cx.obs[e] is SqlValueExpr se && se.op == Qlx.AND)
                return Disjoin(se.left) + Disjoin(se.right);
            return new (e,true);
        }
        QlValue Disjoin(CTree<long, bool> s) // s is not empty
        {
            var rb = s.Last();
            var rp = rb?.key() ?? -1L;
            var right = (QlValue?)cx.obs[rp] ?? SqlNull.Value;
            for (rb = rb?.Previous(); rb is not null; rb = rb.Previous())
                if (cx.obs[rb.key()] is QlValue lf)
                    right = (QlValue)cx.Add(new SqlValueExpr(cx.GetUid(), cx, Qlx.AND,
                        lf, right, Qlx.NO));
            return (QlValue)cx.Add(right);
        }
        /// <summary>
        /// Parse a possibly boolean expression
        /// </summary>
        /// <param name="xp"></param>
        /// <param name="wfok"></param>
        /// <param name="dm">A select tree to the left of a Having clause, or null</param>
        /// <returns>A disjunction of expressions</returns>
        CTree<long, bool> ParseSqlValueDisjunct(BTree<long, object> m)
        {
            var left = ParseSqlValueConjunct(m);
            var r = new CTree<long, bool>(left.defpos, true);
            while ((left.domain.kind == Qlx.BOOLEAN|| left.domain.kind==Qlx.Null) && Match(Qlx.AND))
            {
                Next();
                left = ParseSqlValueConjunct(m);
                r += (left.defpos, true);
            }
            return r;
        }
        QlValue ParseSqlValueConjunct(BTree<long, object> m)
        {
            var wfok = (bool)(m[NestedStatement.WfOK] ?? false);
            var fp = (long)(m[DBObject._From] ?? -1L);
            var left = ParseSqlValueExpression(m);
            if (Match(Qlx.EQL, Qlx.NEQ, Qlx.LSS, Qlx.GTR, Qlx.LEQ, Qlx.GEQ))
            {
                var op = tok;
                var lp = LexDp();
                if (lp == left.defpos)
                    lp = cx.GetUid();
                Next();
                left = (QlValue)cx.Add(new SqlValueExpr(lp, cx, op, left, 
                    ParseSqlValueExpression(m+(DBObject._Domain,Domain.For(left.domain.kind))),
                    Qlx.NO,m));
            } else if (Match(Qlx.REFERENCES) && left.domain.kind==Qlx.REF)
            {
                Next();
                if (cx._Ob(cx.role.dbobjects[lxr.val.ToString()]) is Table ft)
                {
                    Next();
                    left = new TypePredicate(cx.GetUid(), left, true, new BList<Domain>(ft));
                }
            } else if (m[DBObject._Domain] is Domain xp)
            {
                var nd = left.domain.LimitBy(cx, left.defpos, xp);
                if (nd != left.domain && nd != null)
                    left += (DBObject._Domain, nd);
            }
            if (m[DBObject.HavingDom] is Domain dm)
                left = left.Having(cx, dm, LexLp());
            return (QlValue)cx.Add(left);
        }
        QlValue ParseSqlValueExpression(BTree<long, object> m)
        {
            var left = ParseSqlValueTerm(m);
            while ((Domain.UnionDateNumeric.CanTakeValueOf(left.domain)
                || left is SqlReview)
                && Match(Qlx.PLUS, Qlx.MINUS))
            {
                var op = tok;
                var lp = LexDp();
                Next();
                var x = ParseSqlValueTerm(m);
                left = (QlValue)cx.Add(new SqlValueExpr(lp, cx, op, left, x, Qlx.NO, m));
            }
            return (QlValue)cx.Add(left);
        }
        /// <summary>
        /// |   NOT TypedValue
        /// |	Value BinaryOp TypedValue 
        /// |   PeriodPredicate
		/// BinaryOp =	'+' | '-' | '*' | '/' | '||' | SetOp | AND | OR | LT | GT | LEQ | GEQ | EQL | NEQ |':'. 
		/// SetOp = (MULTISET|SET) ( UNION | INTERSECT | EXCEPT ) ( ALL | DISTINCT ) .
        /// </summary>
        /// <param name="t">the expected object type</param>
        /// <param name="wfok">whether to allow a window function</param>
        /// <returns>the sqlValue</returns>
        QlValue ParseSqlValueTerm(BTree<long, object> m)
        {
            var wfok = (bool)(m[NestedStatement.WfOK] ?? false);
            var fp = (long)(m[DBObject._From] ?? -1L);
            bool sign = false, not = false;
            var lp = LexDp();
            if (tok == Qlx.PLUS)
                Next();
            else if (tok == Qlx.MINUS)
            {
                Next();
                sign = true;
            }
            else if (tok == Qlx.NOT)
            {
                Next();
                not = true;
            }
            var left = ParseSqlValueFactor(m);
            if (sign)
                left = new SqlValueExpr(lp, cx, Qlx.MINUS, null, left, Qlx.NO,m)
                    .Constrain(cx, Domain.UnionNumeric);
            else if (not)
                left = left.Invert(cx);
            var imm = Qlx.NO;
            if (Match(Qlx.IMMEDIATELY))
            {
                Next();
                imm = Qlx.IMMEDIATELY;
            }
            if (Match(Qlx.CONTAINS, Qlx.OVERLAPS, Qlx.EQUALS, Qlx.PRECEDES, Qlx.SUCCEEDS))
            {
                var op = tok;
                lp = LexDp();
                Next();
                return (QlValue)cx.Add(new SqlValueExpr(lp, cx,
                    op, left, ParseSqlValueFactor(m+(DBObject._Domain,left.domain)
                    +(NestedStatement.WfOK,wfok)), imm,m));
            }
            while (Match(Qlx.TIMES, Qlx.DIVIDE, Qlx.LIST, Qlx.MULTISET, Qlx.SET))
            {
                Qlx op = tok;
                lp = LexDp();
                switch (op)
                {
                    case Qlx.DIVIDE: goto case Qlx.TIMES;
                    case Qlx.LIST:
                    case Qlx.MULTISET:
                        {
                            var sm = tok;
                            Next();
                            if (Match(Qlx.INTERSECT,Qlx.UNION,Qlx.EXCEPT))
                                op = tok;
                            else
                            {
                                tok = lxr.PushBack(sm);
                                return (QlValue)cx.Add(left);
                            }
                        }
                        break; 
                    case Qlx.SET:goto case Qlx.MULTISET;
                    case Qlx.TIMES:
                        break;
                }
                Qlx md = Qlx.NO;
                if (Match(Qlx.ALL, Qlx.DISTINCT))
                {
                    md = tok;
                    Next();
                }
                Next();
                if (left.domain.kind == Qlx.TABLE)
                    left += (Domain.Kind, Qlx.CONTENT); // must be scalar
                left = (QlValue)cx.Add(new SqlValueExpr(lp, cx, op, left,
                    ParseSqlValueFactor(m+(DBObject._Domain, left.domain)
                    +(NestedStatement.WfOK, wfok)), md, m));
            }
            return (QlValue)cx.Add(left);
        }
        /// <summary>
        /// |	Value '||'  TypedValue 
        /// </summary>
        /// <param name="t">the expected object type</param>
        /// <param name="wfok">whether to allow a window function</param>
        /// <returns>the QlValue</returns>
		QlValue ParseSqlValueFactor(BTree<long, object> m)
        {
            var left = ParseSqlValueEntry(m);
            while (Match(Qlx.CONCATENATE, Qlx.COLON))
            {
                Qlx op = tok;
                Next();
                var wfok = m[NestedStatement.WfOK] ?? false;
                var fp = (long)(m[DBObject._From] ?? -1L);
                var right = ParseSqlValueEntry(m+(DBObject._Domain,left.domain)
                    +(NestedStatement.WfOK,wfok) + (DBObject._From,fp));
                left = new SqlValueExpr(LexDp(), cx, op, left, right, Qlx.NO, m);
                cx.Add(left);
            }
            return left;
        }
        /// <summary>
        /// | 	Value '['  TypedValue ']'
        /// |	ColumnRef  
        /// | 	VariableRef 
        /// |   TypedValue
        /// |   PeriodRef | SYSTEM_TIME
        /// |   id ':'  Value
        /// |	Value '.' Member_id
        /// |   Value IN '(' RowSet | (Value {',' Value })')'
        /// |   Value IS [NOT] NULL
        /// |   Value IS [NOT] MEMBER OF Value
        /// |   Value IS [NOT] BETWEEN Value AND Value
        /// |   Value IS [NOT] OF '(' [ONLY] id {',' [ONLY] id } ')'
        /// |   Value IS [NOT] LIKE Value [ESCAPE TypedValue ]
        /// |   Value COLLATE id
        /// </summary>
        /// <param name="t">the expected object type</param>
        /// <param name="wfok">whether to allow a window function</param>
        /// <returns>the sqlValue</returns>
		QlValue ParseSqlValueEntry(BTree<long, object> m)
        {
            var wfok = m[NestedStatement.WfOK] ?? false;
            var fp = (long)(m[DBObject._From] ?? -1L);
            var left = ParseSqlValueItem(m);
            if (Match(Qlx.EOF))
                return left;
            bool invert = false;
            var lp = LexDp();
            while (tok == Qlx.DOTTOKEN || tok == Qlx.LBRACK)
                if (tok == Qlx.DOTTOKEN)
                {
                    // could be tble alias, block id, instance id etc
                    Next();
                    if (tok == Qlx.TIMES)
                    {
                        lp = LexDp();
                        Next();
                        return new SqlStar(lp, cx, left.defpos);
                    }
                    var n = new Ident(this);
                    Mustbe(Qlx.Id);
                    if (tok == Qlx.LPAREN)
                    {
                        var ps = CList<long>.Empty;
                        Next();
                        if (tok != Qlx.RPAREN)
                            ps = ParseSqlValueList(m);
                        cx.Add(left);
                        var ut = left.domain; // care, the methodInfos may be missing some later methods
                        if (cx._Ob(ut.defpos) is not Domain u || u.infos[cx.role.defpos] is not ObInfo oi)
                            throw new DBException("42105").Add(Qlx.TYPE);
                        var ar = cx.db.Signature(cx,ps);
                        var pr = cx._Ob(oi.methodInfos[n.ident]?[ar] ?? -1L) as Method
                            ?? throw new DBException("42173", n);
                        left = new SqlMethodCall(lp, cx, pr, ps, left);
                        Mustbe(Qlx.RPAREN);
                        left = (QlValue)cx.Add(left);
                    }
                    else
                    {
                        var oi = left.infos[cx.role.defpos];
                        if (oi is null || oi.names == Names.Empty)
                            oi = left.domain.infos[cx.role.defpos];
                        var cp = oi?.names[n.ident].Item2 ?? -1L;
                        if (cp == 0L) throw new DBException("42000");
                        var el = new QlInstance(n, cx, lp, cp);
                        left = (QlValue)cx.Add(new SqlValueExpr(cx.GetUid(), cx, Qlx.DOTTOKEN, left, el, Qlx.NO, m));
                    }
                }
                else // tok==Qlx.LBRACK
                {
                    Next();
                    left = new SqlValueExpr(lp, cx, Qlx.LBRACK, left,
                        ParseSqlValue(m + (DBObject._Domain,Domain.Int) + (DBObject._From,fp)), Qlx.NO);
                    Mustbe(Qlx.RBRACK);
                }
            var xp = (Domain)(m[DBObject._Domain] ?? Domain.Content);
            if (tok == Qlx.IS)
            {
                if (!xp.CanTakeValueOf(Domain.Bool))
                    throw new DBException("42000",DBObject.Uid(LexLp()));
                Next();
                bool b = true;
                if (tok == Qlx.NOT)
                {
                    Next();
                    b = false;
                }
                if (tok == Qlx.OF)
                {
                    Next();
                    Mustbe(Qlx.LPAREN);
                    var r = BList<Domain>.Empty;
                    var es = CList<long>.Empty;
                    var t1 = ParseDataType();
                    lp = LexDp();
                    r += t1;
                    while (tok == Qlx.COMMA)
                    {
                        Next();
                        t1 = ParseDataType();
                        lp = LexDp();
                        r += t1;
                    }
                    Mustbe(Qlx.RPAREN);
                    return (QlValue)cx.Add(new TypePredicate(lp, left, b, r));
                }
                Mustbe(Qlx.NULL);
                return (QlValue)cx.Add(new NullPredicate(lp, left, b));
            }
            var savestart = lxr.start;
            if (tok == Qlx.NOT)
            {
                if (!xp.CanTakeValueOf(Domain.Bool))
                    throw new DBException("42000",DBObject.Uid(LexLp()));
                Next();
                invert = true;
            }
            if (tok == Qlx.BETWEEN)
            {
                if (!xp.CanTakeValueOf(Domain.Bool))
                    throw new DBException("42000",DBObject.Uid(LexLp()));
                Next();
                var od = left.domain;
                var lw = ParseSqlValueTerm(m+(DBObject._Domain,od)+(DBObject._From,fp));
                Mustbe(Qlx.AND);
                var hi = ParseSqlValueTerm(m+(DBObject._Domain, od)+(DBObject._From, fp));
                return (QlValue)cx.Add(new BetweenPredicate(lp, cx, left, !invert, lw, hi));
            }
            if (tok == Qlx.LIKE)
            {
                if (!(xp.CanTakeValueOf(Domain.Bool) &&
                    Domain.Char.CanTakeValueOf(left.domain)))
                    throw new DBException("42000",DBObject.Uid(LexLp()));
                Next();
                LikePredicate k = new(lp, cx, left, !invert, 
                    ParseSqlValue(m+(DBObject._Domain,Domain.Char)+(DBObject._From, fp)), null);
                if (Match(Qlx.ESCAPE))
                {
                    Next();
                    k += (cx, LikePredicate.Escape, 
                        ParseSqlValueItem(m+(DBObject._Domain, Domain.Char)+(DBObject._From,fp))?.defpos ?? -1L);
                }
                return (QlValue)cx.Add(k);
            }
#if SIMILAR
            if (Match(Sqlx.LIKE_REGEX))
            {
                            if (!cx._Domain(tp).CanTakeValueOf(Domain.Bool))
                    throw new DBException("42000",DBObject.Uid(LexLp()));
                Next();
                SimilarPredicate k = new SimilarPredicate(left, !invert, ParseSqlValue(), null, null);
                if (Match(Sqlx.FLAG))
                {
                    Next();
                    k.flag = ParseSqlValue(-1);
                }
                return (SqlValue)cx.Add(k);
            }
            if (Match(Sqlx.SIMILAR))
            {
                            if (!cx._Domain(tp).CanTakeValueOf(Domain.Bool))
                    throw new DBException("42000",DBObject.Uid(LexLp()));
                Next();
                Mustbe(Sqlx.TO);
                SimilarPredicate k = new SimilarPredicate(left, !invert, ParseSqlValue(), null, null);
                if (Match(Sqlx.ESCAPE))
                {
                    Next();
                    k.escape = ParseSqlValue(Domain.Char.defpos);
                }
                return (SqlValue)cx.Add(k);
            }
#endif
            if (tok == Qlx.IN)
            {
                if (!xp.CanTakeValueOf(Domain.Bool))
                    throw new DBException("42000",DBObject.Uid(LexLp()));
                Next();
                InPredicate n = new InPredicate(lp, cx, left) +
                    (QuantifiedPredicate.Found, !invert);
                var tp = tok;
                if (tok == Qlx.LPAREN || tok == Qlx.LBRACK)
                {
                    Next();
                    if (Match(Qlx.SELECT, Qlx.TABLE, Qlx.VALUES))
                    {
                        RowSet rs = ParseQueryExpression(m+(DBObject._Domain,Domain.TableType));
                        cx.Add(rs);
                        n += (cx, QuantifiedPredicate._Select, rs.defpos);
                    }
                    else
                        n += (cx, QuantifiedPredicate.Vals, 
                            ParseSqlValueList(m+(DBObject._Domain,left.domain)));
                    Mustbe((tp == Qlx.LPAREN) ? Qlx.RPAREN : Qlx.RBRACK);
                }
                else
                {
                    var vl = ParseSqlValue(m+
                        (DBObject._Domain, cx.Add(
                            new Domain(cx.GetUid(), Qlx.COLLECT, left.domain))));
                    n += (cx, QlValue.Val, vl.defpos);
                }
                return (QlValue)cx.Add(n);
            }
            if (Match(Qlx.MEMBER))
            {
                if (!xp.CanTakeValueOf(Domain.Bool))
                    throw new DBException("42000",DBObject.Uid(LexLp()));
                Next();
                Mustbe(Qlx.OF);
                var dm = (Domain)cx.Add(new Domain(cx.GetUid(), Qlx.MULTISET, xp));
                return (QlValue)cx.Add(new MemberPredicate(LexDp(), cx, left,
                    !invert, ParseSqlValue(m+(DBObject._Domain,dm))));
            }
            if (invert)
            {
                tok = lxr.PushBack(Qlx.NOT);
                lxr.pos = lxr.start - 1;
                lxr.start = savestart;
            }
            else
            if (Match(Qlx.COLLATE))
                left = ParseCollateExpr(left);
            return (QlValue)cx.Add(left);
        }
        /// <summary>
        /// |	Value Collate 
        /// </summary>
        /// <param name="e">The QlValue</param>
        /// <returns>The collated QlValue</returns>
        QlValue ParseCollateExpr(QlValue e)
        {
            Next();
            var o = lxr.val;
            Mustbe(Qlx.Id);
            var ci = new CultureInfo(o.ToString());
            e += (Domain.Culture, ci);
            return (QlValue)cx.Add(e);
        }
        /// <summary>
        ///  Value= [NEW} MethodCall
        /// | 	FunctionCall 
        /// |	VALUES  '('  Value { ','  Value } ')' { ',' '('  Value { ','  Value } ')' }
        /// |	Subquery
        /// |   TypedValue
        /// |   ARRAY Subquery
        /// |	( MULTISET | ARRAY ) '['  Value { ','  Value } ']'
        /// |   ROW '(' Value { ',' Value } ')'
        /// | 	TABLE '('  Value ')' 
        /// |	TREAT '('  Value AS Sub_Type ')'  
        /// |   '[' DocArray ']'
        /// |   '{' Document '}'
        /// |   '$lt;' Xml '$gt;' 
        /// Predicate = Any | At | Between | Comparison | QuantifiedComparison | Current | Every | Exists | In | Like | Member | Null | Of 
        /// | Some | Unique .
        /// Any = ANY '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
        /// At = ColumnRef AT TypedValue .
        /// Between =  TypedValue [NOT] BETWEEN [SYMMETRIC|ASYMMETRIC]  TypedValue AND TypedValue .
        /// Comparison =  TypedValue CompOp TypedValue .
        /// CompOp = '=' | '<>' | '<' | '>' | '<=' | '>=' .
        /// QuantifiedComparison =  TypedValue CompOp (ALL|SOME|ANY) Subquery .
        /// Current = CURRENT '(' ColumnRef ')'.
        /// Current and At can be used on default temporal TableColumns of temporal tables. See section 7.12.
        /// Every = EVERY '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
        /// Exists = EXISTS QueryExpression .
        /// FuncOpt = [FILTER '(' WHERE SearchCondition ')'] [OVER WindowSpec] .
        /// The presence of the OVER keyword makes a window function. In accordance with SQL2003-02 section 4.15.3, window functions can only be used in the select tree of a RowSetSpec or SelectSingle or the order by clause of a “simple tble query” as defined in section 7.5 above. Thus window functions cannot be used within expressions or as function arguments.
        /// In =  TypedValue [NOT] IN '(' QueryExpression | (  TypedValue { ','  TypedValue } ) ')' .
        /// Like =  TypedValue [NOT] LIKE string .
        /// Member =  TypedValue [ NOT ] MEMBER OF TypedValue .
        /// Null =  TypedValue IS [NOT] NULL .
        /// Of =  TypedValue IS [NOT] OF '(' [ONLY] Type {','[ONLY] Type } ')' .
        /// Some = SOME '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
        /// Unique = UNIQUE QueryExpression .
        /// VariableRef =	{ Scope_id '.' } Variable_id .
        /// ColumnRef =	[ TableOrAlias_id '.' ]  Column_id 
        /// 	| TableOrAlias_id '.' (ROW | PARTITION | VERSIONING | CHECK) .
		/// FunctionCall = NumericValueFunction | StringValueFunction | DateTimeFunction | SetFunctions | XMLFunction | UserFunctionCall | MethodCall .
		/// NumericValueFunction = AbsolutValue | Avg | Cast | Ceiling | Coalesce | Correlation | Count | Covariance | Exponential | Extract | Floor | Grouping | Last | LengthExpression | Maximum | Minimum | Modulus 
        ///     | NaturalLogarithm | Next | Nullif | Percentile | Ref | PowerFunction | Rank | Regression | RowNumber | SquareRoot | StandardDeviation | Sum | Variance | HttpGet .
		/// AbsolutValue = ABS '('  TypedValue ')' .
		/// Avg = AVG '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
		/// Cast = CAST '('  TypedValue AS Type ')' .
		/// Ceiling = (CEIL|CEILING) '('  TypedValue ')' .
		/// Coalesce = COALESCE '('  TypedValue {','  TypedValue } ')'
		/// Corelation = CORR '('  TypedValue ','  TypedValue ')' FuncOpt .
		/// Count = COUNT '(' '*' ')'
		/// | COUNT '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
		/// Covariance = (COVAR_POP|COVAR_SAMP) '('  TypedValue ','  TypedValue ')' FuncOpt .
        /// RowType = SCHEMA '(' ObjectName ')' . 
		/// WindowSpec = Window_id | '(' WindowDetails ')' .
		/// Exponential = EXP '('  TypedValue ')' .
		/// Extract = EXTRACT '(' ExtractField FROM TypedValue ')' .
		/// ExtractField =  YEAR | MONTH | DAY | HOUR | MINUTE | SECOND.
		/// Floor = FLOOR '('  TypedValue ')' .
		/// Grouping = GROUPING '(' ColumnRef { ',' ColumnRef } ')' .
		/// Last = LAST ['(' ColumnRef ')' OVER WindowSpec ] .
		/// LengthExpression = (CHAR_LENGTH|CHARACTER_LENGTH|OCTET_LENGTH) '('  TypedValue ')' .
		/// Maximum = MAX '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
		/// Minimum = MIN '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
		/// Modulus = MOD '('  TypedValue ','  TypedValue ')' .
		/// NaturalLogarithm = LN '('  TypedValue ')' .
		/// Next = NEXT ['(' ColumnRef ')' OVER WindowSpec ] .
		/// Nullif = NULLIF '('  TypedValue ','  TypedValue ')' .
		/// Percentile = (PERCENTILE_CONT|PERCENTILE_DISC) '('  TypedValue ')' WithinGroup .
		/// Ref = REF ['('Value IN TypedValue ')'] .
		/// PowerFunction = POWER '('  TypedValue ','  TypedValue ')' .
		/// Rank = (CUME_DIST|DENSE_RANK|PERCENT_RANK|RANK) '('')' OVER WindowSpec 
		///   | (DENSE_RANK|PERCENT_RANK|RANK|CUME_DIST) '('  TypedValue {','  TypedValue } ')' WithinGroup .
		/// Regression = (REGR_SLOPE|REGR_INTERCEPT|REGR_COUNT|REGR_R2|REGR_AVVGX| REGR_AVGY|REGR_SXX|REGR_SXY|REGR_SYY) '('  TypedValue ','  TypedValue ')' FuncOpt .
		/// RowNumber = ROW_NUMBER '('')' OVER WindowSpec .
		/// SquareRoot = SQRT '('  TypedValue ')' .
		/// StandardDeviation = (STDDEV_POP|STDDEV_SAMP) '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
		/// Sum = SUM '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
		/// DateTimeFunction = CURRENT_DATE | CURRENT_TIME | LOCALTIME | CURRENT_TIMESTAMP | LOCALTIMESTAMP .
		/// StringValueFunction = Substring | Fold | Transcode | Transliterate | Trim | Overlay | Normalise | TypeUri | XmlAgg .
		/// Substring = SUBSTRING '('  TypedValue FROM TypedValue [ FOR TypedValue ] ')' .
		/// Fold = (UPPER|LOWER) '('  TypedValue ')' .
		/// Trim = TRIM '(' [[LEADING|TRAILING|BOTH] [character] FROM]  TypedValue ')' .
		/// Variance = (VAR_POP|VAR_SAMP) '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
        /// TypeUri = TYPE_URI '('  TypedValue ')' .
		/// XmlAgg = XMLAGG '('  TypedValue ')' .
		/// SetFunction = Cardinality | Collect | Element | Fusion | Intersect | Set .
		/// Collect = CARDINALITY '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt  .
		/// Fusion = FUSION '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt  .
		/// Intersect = INTERSECT '(' [DISTINCT|ALL]  TypedValue) ')' FuncOpt .
		/// Cardinality = CARDINALITY '('  TypedValue ')' .
		/// Element = ELEMENT '('  TypedValue ')' .
		/// Set = SET '('  TypedValue ')' .
		/// XMLFunction = 	XMLComment | XMLConcat | XMLElement | XMLForest | XMLParse | XMLProc | XMLRoot | XMLAgg | XPath .
		/// XPath is not in the SQL2003 standard but has become popular. See section 5.9.
		/// XMLComment = XMLCOMMENT '('  TypedValue ')' .
		/// XMLConcat = XMLCONCAT '('  TypedValue {','  TypedValue } ')' .
		/// XMLElement = XMLELEMENT '(' NAME id [ ',' Namespace ] [',' AttributeSpec ]{ ','  TypedValue } ')' .
		/// Namespace = XMLNAMESPACES '(' NamespaceDefault |( string AS id {',' string AS id }) ')' .
		/// NamespaceDefault = (DEFAULT string) | (NO DEFAULT) .
		/// AttributeSpec = XMLATTRIBUTES '(' NamedValue {',' NamedValue }')' .
		/// NamedValue =  TypedValue [ AS id ] .
		/// XMLForest = XMLFOREST '(' [ Namespace ','] NamedValue { ',' NamedValue } ')' .
		/// XMLParse = XMLPARSE '(' CONTENT TypedValue ')' .
		/// XMLProc = XMLPI '(' NAME id [','  TypedValue ] ')' .
		/// XMLRoot = XMLROOT '('  TypedValue ',' VERSION (TypedValue | NO VALUE) [','STANDALONE (YES|NO|NO VALUE)] ')' .
		/// NO VALUE is the default for the standalone property.
		/// XPath = XMLQUERY '('  TypedValue ',' xml ')' .
        /// HttpGet = HTTP GET url_Value [AS mime_string] .
        /// Level = LEVEL id ['-' id] GROUPS { id } REFERENCES { id }.
		/// MethodCall = 	Value '.' Method_id  [ '(' [  TypedValue { ','  TypedValue } ] ')']
		/// 	|	'('  TypedValue AS Type ')' '.' Method_id  [ '(' [  TypedValue { ','  TypedValue } ] ')']
		///     |	Type'::' Method_id [ '(' [  TypedValue { ','  TypedValue } ] ')' ] .
        /// </summary>
        /// <returns>the ql value</returns>
        internal QlValue ParseSqlValueItem(BTree<long, object> m)
        {
            QlValue r;
            var lp = LexDp();
            var xp = m[DBObject._Domain] as Domain ?? Domain.Content;
            if (tok == Qlx.QMARK && cx.parse==ExecuteStatus.Prepare)
            {
                Next();
                var qm = new SqlLiteral(lp, new TQParam(Domain.Content, lp));
                cx.qParams += qm.defpos;
                return qm;
            }
            if (Match(Qlx.LEVEL))
            {
                return (QlValue)cx.Add(new SqlLiteral(LexDp(), TLevel.New(MustBeLevel())));
            }
            Match(Qlx.SCHEMA, Qlx.LABELS, Qlx.ELEMENTID, Qlx.TYPE, // we may get these non-reserved words
                Qlx.TABLE, Qlx.EXTRACT, Qlx.FIRST_VALUE, Qlx.GROUPING, Qlx.HTTP, Qlx.LAST_VALUE, Qlx.LAST_DATA,Qlx.RANK,
    Qlx.CHAR_LENGTH, Qlx.WITHIN, Qlx.REF, Qlx.ROW_NUMBER, Qlx.SUBSTRING, Qlx.COLLECT, Qlx.INTERSECTION,
    Qlx.ELEMENT, Qlx.USER, Qlx.VERSIONING, Qlx.MULTISET, Qlx.LIST, Qlx.VALUES);
            StartStdFunctionRefs();
            if (Match(Qlx.Id, Qlx.FIRST, Qlx.NEXT, Qlx.LAST, Qlx.CHECK, Qlx.TYPE_URI)) // Id or pseudo ident
            {
                QlValue vr = ParseVarOrColumn(m);
                if (Match(Qlx.EOF))
                    return vr;
                if (tok == Qlx.DOUBLECOLON)
                {
                    Next();
                    if (vr.name == null || cx._Ob(cx.role.dbobjects[vr.name]) is not Domain ut
                        || ut.infos[cx.role.defpos] is not ObInfo oi)
                        throw new DBException("42139", vr.name ?? "??").Mix();
                    var name = new Ident(this);
                    Mustbe(Qlx.Id);
                    lp = LexDp();
                    Mustbe(Qlx.LPAREN);
                    var ps = ParseSqlValueList(m);
                    Mustbe(Qlx.RPAREN);
                    var n = cx.db.Signature(cx,ps);
                    var me = cx._Ob(oi.methodInfos[name.ident]?[n] ?? -1L) as Method
                        ?? throw new DBException("42132", name.ident, ut.name).Mix();
                    if (me.methodType != PMethod.MethodType.Static)
                        throw new DBException("42140").Mix();
                    var fc = new SqlMethodCall(lp, cx, me, ps, vr);
                    return (QlValue)cx.Add(fc);
                }
                return (QlValue)cx.Add(vr);
            }
            if (Match(Qlx.EXISTS, Qlx.UNIQUE))
            {
                Qlx op = tok;
                Next();
                var lb = Mustbe(Qlx.LPAREN,Qlx.LBRACE);
                var de = ParseStatements(m);
                Mustbe((lb==Qlx.LPAREN)?Qlx.RPAREN:Qlx.RBRACE);
                if (op == Qlx.EXISTS)
                    return (QlValue)cx.Add(new ExistsPredicate(LexDp(), cx, 
                        cx.result as RowSet??EmptyRowSet.Empty));
                else
                    return (QlValue)cx.Add(new UniquePredicate(LexDp(), cx, 
                        cx.result as RowSet ?? EmptyRowSet.Empty));
            }
            if (Match( Qlx.CHARLITERAL, Qlx.INTEGERLITERAL, Qlx.NUMERICLITERAL, Qlx.NULL,
            Qlx.REALLITERAL, Qlx.BLOBLITERAL, Qlx.BOOLEANLITERAL))
            {
                r = new SqlLiteral(LexDp(), xp.Coerce(cx,lxr.val));
                Next();
                return (QlValue)cx.Add(r);
            }
            // pseudo functions
            StartDataType();
            switch (tok)
            {
                case Qlx.LIST:
                    {
                        Next();
                        if (Match(Qlx.LPAREN))
                        {
                            lp = LexDp();
                            Next();
                            if (tok == Qlx.SELECT)
                            {
                                var st = lxr.start;
                                var cs = ParseSelectStatement(m+(DBObject._Domain, Domain.Null));
                                Mustbe(Qlx.RPAREN);
                                return (QlValue)cx.Add(new QlValueQuery(lp, cx,
                                    (RowSet)(cx.obs[cs.result] ?? throw new DBException("42000", "Array")),
                                    xp, cs.defpos));
                            }
                            throw new DBException("22204");
                        }
                        Mustbe(Qlx.LBRACK);
                        var et = (xp.kind == Qlx.CONTENT) ? xp
                            : xp.elType ?? throw new DBException("42000", DBObject.Uid(LexLp()));
                        var v = ParseSqlValueList(m+(DBObject._Domain, et));
                        if (v.Length == 0)
                            throw new DBException("22103").ISO();
                        Mustbe(Qlx.RBRACK);
                        return (QlValue)cx.Add(new SqlValueList(lp, cx, xp, v));
                    }
                case Qlx.ARRAY:
                    {
                        Next();
                        Mustbe(Qlx.LBRACK);
                        var et = (xp.kind == Qlx.CONTENT) ? xp
                            : xp.elType ?? throw new DBException("42000",DBObject.Uid(LexLp()));
                        var vs = CList<(long, long)>.Empty;
                        var k = (QlValue)cx.Add(ParseSqlValue(m+(DBObject._Domain,Domain.Int))
                            ??throw new DBException("42161","INT value",tok));
                        Mustbe(Qlx.EQL);
                        var v = (QlValue)cx.Add(ParseSqlValue(m+(DBObject._Domain, et))
                            ?? throw new DBException("42161", et, tok));
                        vs += (k.defpos, v.defpos);
                        while (Match(Qlx.COMMA))
                        {
                            Next();
                            k = (QlValue)cx.Add(ParseSqlValue(m+(DBObject._Domain, Domain.Int))
                                ?? throw new DBException("42161", "INT value", tok));
                            Mustbe(Qlx.EQL);
                            v = (QlValue)cx.Add(ParseSqlValue(m+(DBObject._Domain, et))
                                ?? throw new DBException("42161", et, tok));
                            vs += (k.defpos, v.defpos);
                        }
                        if (vs.Length == 0)
                            throw new DBException("22103").ISO();
                        Mustbe(Qlx.RBRACK);
                        return (QlValue)cx.Add(new SqlValueArray(lp, cx, xp, vs));
                    }

                case Qlx.SCHEMA:
                    {
                        Next();
                        Mustbe(Qlx.LPAREN);
                        var (ob, n) = ParseObjectName();
                        if (Match(Qlx.COLUMN))
                        {
                            Next();
                            var cn = lxr.val;
                            Mustbe(Qlx.Id);
                            if (ob is not Table tb)
                                throw new DBException("42107", n).Mix();
                            if (cx._Dom(tb.defpos) is not Domain ft ||
                                cx._Ob(ft.ColFor(cx, cn.ToString())) is not DBObject oc)
                                throw new DBException("42112", cn.ToString());
                            ob = oc;
                        }
                        r = new SqlLiteral(lp, new TInt(ob.lastChange));
                        Mustbe(Qlx.RPAREN);
                        return (QlValue)cx.Add(r);
                    }
                case Qlx.CURRENT_DATE:
                    {
                        Next();
                        return (QlValue)cx.Add(new SqlFunction(LexLp(), lp, cx, Qlx.CURRENT_DATE,
                            null, null, null, Qlx.NO));
                    }
                case Qlx.CURRENT_ROLE:
                    {
                        Next();
                        return (QlValue)cx.Add(new SqlFunction(LexLp(), lp, cx, Qlx.CURRENT_ROLE,
                            null, null, null, Qlx.NO));
                    }
                case Qlx.CURRENT_TIME:
                    {
                        Next();
                        return (QlValue)cx.Add(new SqlFunction(LexLp(),lp, cx, Qlx.CURRENT_TIME,
                            null, null, null, Qlx.NO));
                    }
                case Qlx.CURRENT_TIMESTAMP:
                    {
                        Next();
                        return (QlValue)cx.Add(new SqlFunction(LexLp(), lp, cx, Qlx.CURRENT_TIMESTAMP,
                            null, null, null, Qlx.NO));
                    }
                case Qlx.USER:
                    {
                        Next();
                        return (QlValue)cx.Add(new SqlFunction(LexLp(), lp, cx, Qlx.USER,
                            null, null, null, Qlx.NO));
                    }
                case Qlx.DATE: // also TIME, TIMESTAMP, INTERVAL
                    {
                        Qlx tk = tok;
                        Next();
                        var o = lxr.val;
                        lp = LexDp();
                        if (tok == Qlx.CHARLITERAL)
                        {
                            Next();
                            return new SqlDateTimeLiteral(lp, cx, Domain.For(tk), o.ToString());
                        }
                        else
                            return (QlValue)cx.Add(new SqlLiteral(lp, o));
                    }
                case Qlx.INTERVAL:
                    {
                        Next();
                        var o = lxr.val;
                        Mustbe(Qlx.CHARLITERAL);
                        Domain di = ParseIntervalType();
                        return (QlValue)cx.Add(new SqlDateTimeLiteral(lp, cx, di, o.ToString()));
                    }
          /*      case Qlx.JSON:
                    {
                        Next();
                        Mustbe(Qlx.LPAREN);
                        var v = ParseSqlValue(new BTree<long, object>(DBObject._Domain, Domain.Content));
                        Mustbe(Qlx.RPAREN);
                        var sb = new StringBuilder();
                        v.ValueJson(cx, sb);
                        return (QlValue)cx.Add(new SqlLiteral(cx.GetUid(),new TChar(sb.ToString())));
                    } */
                case Qlx.LPAREN:// subquery
                    {
                        Next();
                        var tk = tok;
                        var ox = cx.result;
                        if (Match(Qlx.SELECT, Qlx.MATCH))
                        {
                            var on = cx.names;
                            var od = cx.defs;
                            var oa = cx.anames;
                            cx.defs = BTree<long, Names>.Empty;
                            cx.names = Names.Empty;
                            cx.anames = Names.Empty;
                            var es = (tk == Qlx.MATCH) ? ParseStatements(m + (DBObject.Scope, LexLp()))
                             : ParseStatement(m + (DBObject.Scope, LexLp()));
                            cx.result = es.domain;
                            Mustbe(Qlx.RPAREN);
                            var qv = new QlValueQuery(cx.GetUid(), cx, es.domain, xp, es.defpos)
                                + (RowSet._Scalar, true);
                            cx.result = xp;
                            cx.defs = od;
                            cx.names = on;
                            cx.anames = oa;
                            return (QlValue)cx.Add(qv);
                        }
                        Domain et = Domain.Null;
                        switch (xp.kind)
                        {
                            case Qlx.ARRAY:
                            case Qlx.MULTISET:
                            case Qlx.SET:
                            case Qlx.LIST:
                                et = xp.elType ?? Domain.Null;
                                break;
                            case Qlx.CONTENT:
                                et = Domain.Content;
                                break;
                            case Qlx.ROW:
                                break;
                            default:
                                var v = ParseSqlValue(m);
                                if (v is SqlLiteral sl)
                                    v = (QlValue)cx.Add(new SqlLiteral(lp, xp.Coerce(cx, sl.val)));
                                //                         Mustbe(Qlx.RPAREN);
                                return v;
                        }
                        var fs = BList<DBObject>.Empty;
                        for (var i = 0; ; i++)
                        {
                            var it = ParseSqlValue(m+(DBObject._Domain,et ??
                                xp.representation[xp[i] ?? -1L] ?? Domain.Content));
                            if (tok == Qlx.AS)
                            {
                                lp = LexDp();
                                Next();
                                var ic = new Ident(this);
                                Mustbe(Qlx.Id);
                                it += (DBObject._Alias, ic.ToString());
                                cx.Add(it);
                            }
                            fs += it;
                            if (tok != Qlx.COMMA)
                                break;
                            Next();
                        }
                        Mustbe(Qlx.RPAREN);
                        if (fs.Length == 1 && fs[0] is QlValue w)
                            return (QlValue)cx.Add(w);
                        return (QlValue)cx.Add(new SqlRow(lp, cx, fs));
                    }
                case Qlx.MULTISET:
                    {
                        Next();
                        if (Match(Qlx.LPAREN))
                            return ParseSqlValue(m);
                        Mustbe(Qlx.LBRACK);
                        var v = ParseSqlValueList(m);
                        if (v.Length == 0)
                            throw new DBException("22103").ISO();
                        Mustbe(Qlx.RBRACK);
                        return (QlValue)cx.Add(new SqlValueMultiset(lp, cx, xp, v));
                    }
                case Qlx.SET:
                    {
                        Next();
                        if (Match(Qlx.LPAREN))
                            return ParseSqlValue(m);
                        Mustbe(Qlx.LBRACK);
                        var v = ParseSqlValueList(m);
                        if (v.Length == 0)
                            throw new DBException("22103").ISO();
                        Mustbe(Qlx.RBRACK);
                        return (QlValue)cx.Add(new SqlValueSet(lp, cx, xp, v));
                    }
                case Qlx.NEW:
                    {
                        Next();
                        var o = new Ident(this);
                        Mustbe(Qlx.Id);
                        lp = LexDp();
                        if (cx._Ob(cx.role.dbobjects[o.ident]) is not Domain ut
                            || ut.infos[cx.role.defpos] is not ObInfo oi)
                            throw new DBException("42142").Mix();
                        Mustbe(Qlx.LPAREN);
                        var ps = ParseSqlValueList(m+(DBObject._Domain,ut));
                        var n = cx.db.Signature(cx, ps);
                        Mustbe(Qlx.RPAREN);
                        if (cx._Ob(oi.methodInfos[o.ident]?[n] ?? -1L) is not Method me)
                        {
                            if (ut.Length != 0 && ut.Length != (int)n.Count)
                                throw new DBException("42142").Mix();
                            return (QlValue)cx.Add(new SqlDefaultConstructor(o.uid, cx, ut, ps));
                        }
                        if (me.methodType != PMethod.MethodType.Constructor)
                            throw new DBException("42142").Mix();
                        return (QlValue)cx.Add(new SqlProcedureCall(o.uid, cx, me, ps));
                    }
                case Qlx.ROW:
                    {
                        Next();
                        if (Match(Qlx.LPAREN))
                        {
                            lp = LexDp();
                            Next();
                            var v = ParseSqlValueList(m);
                            Mustbe(Qlx.RPAREN);
                            return (QlValue)cx.Add(new SqlRow(lp, cx, xp, v));
                        }
                        throw new DBException("42135", "ROW").Mix();
                    }
                case Qlx.TABLE: // allowed by 6.39
                    {
                        Next();
                        var lf = ParseSqlValue(m+(DBObject._Domain,Domain.TableType));
                        return (QlValue)cx.Add(lf);
                    }

                case Qlx.TIME: goto case Qlx.DATE;
                case Qlx.TIMESTAMP: goto case Qlx.DATE;
                case Qlx.TREAT:
                    {
                        Next();
                        Mustbe(Qlx.LPAREN);
                        var v = ParseSqlValue(m);
                        Mustbe(Qlx.RPAREN);
                        Mustbe(Qlx.AS);
                        var dt = ParseDataType();
                        return (QlValue)cx.Add(new SqlTreatExpr(lp, v, dt));//.Needs(v);
                    }
                case Qlx.CASE:
                    {
                        Next();
                        QlValue? v = null;
                        var cp = new BTree<long,object>(DBObject._Domain,Domain.Bool);
                        Domain rd = Domain.Content;
                        if (tok != Qlx.WHEN)
                        {
                            v = ParseSqlValue(m);
                            cx.Add(v);
                            cp += (DBObject._Domain,v.domain);
                        }
                        var cs = BList<(long, long)>.Empty;
                        var wh = CList<long>.Empty;
                        while (Mustbe(Qlx.WHEN, Qlx.ELSE) == Qlx.WHEN)
                        {
                            var w = ParseSqlValue(cp);
                            cx.Add(w);
                            wh += w.defpos;
                            while (v != null && tok == Qlx.COMMA)
                            {
                                Next();
                                w = ParseSqlValue(cp);
                                cx.Add(w);
                                wh += w.defpos;
                            }
                            Mustbe(Qlx.THEN);
                            var x = ParseSqlValue(m);
                            cx.Add(x);
                            rd = rd.Constrain(cx, lp, x.domain);
                            for (var b = wh.First(); b != null; b = b.Next())
                                if (b.value() is long p)
                                    cs += (p, x.defpos);
                        }
                        var el = ParseSqlValue(m);
                        cx.Add(el);
                        rd = rd.Constrain(cx, lp, el.domain);
                        Mustbe(Qlx.END);
                        return (QlValue)cx.Add((v == null) ? (QlValue)new SqlCaseSearch(lp, cx, rd, cs, el.defpos)
                            : new SqlCaseSimple(lp, cx, rd, v, cs, el.defpos));
                    }
                case Qlx.VALUE:
                    {
                        Next();
                        QlValue vbl = new(new Ident("VALUE", lp), BList<Ident>.Empty, cx, xp);
                        return (QlValue)cx.Add(vbl);
                    }
                case Qlx.VALUES:
                    {
                        Next();
                        var v = ParseSqlValueList(m);
                        return (QlValue)cx.Add(new SqlRowArray(lp, cx, xp, v));
                    }
                case Qlx.LBRACE:
                    {
                        var v = BList<DBObject>.Empty;
                        var ns = CTree<string,long>.Empty;
                        var cs = CTree<int,long>.Empty;
                        Next();
                        if (tok != Qlx.RBRACE)
                        {
                            var (n, sv) = GetDocItem(lp,xp);
                            if (n.ident is string nn && nn!="" && char.IsLetter(nn[0]))
                            {
                                if (cx.names[nn].Item2 is long cp && cp > 0)
                                    cs += ((int)cs.Count, cp);
                                else throw new DBException("42112", nn);
                            }
                            v += cx.Add(sv + (ObInfo.Name, n.ident));
                        }
                        while (tok == Qlx.COMMA)
                        {
                            Next();
                            var (n, sv) = GetDocItem(lp, xp);
                            if (n.ident is string nn && nn != "" && char.IsLetter(nn[0]))
                            {
                                if (cx.names[nn].Item2 is long cp && cp > 0)
                                    cs += ((int)cs.Count, cp);
                                else throw new DBException("42112", nn);
                            }
                            v += cx.Add(sv + (ObInfo.Name, n.ident));
                        }
                        Mustbe(Qlx.RBRACE);
                        return (QlValue)cx.Add(new SqlRow(cx.GetUid(), cx, v)+(Domain.RowType,cs));
                    }
                case Qlx.LBRACK:
                    {
                        if (xp.kind is Qlx.SET)
                        {
                            Next();
                            var v = ParseSqlValueList(m);
                            if (v.Length == 0)
                                throw new DBException("22103").ISO();
                            Mustbe(Qlx.RBRACK);
                            return (QlValue)cx.Add(new SqlValueSet(lp, cx, xp, v));
                        }
                        return (QlValue)cx.Add(ParseSqlDocArray());
                    }
            }
            // "SQLFUNCTIONS"
            Qlx kind;
            QlValue? val = null;
            QlValue? op1 = null;
            QlValue? op2 = null;
            CTree<long, bool>? filter = null;
            Qlx mod = Qlx.NO;
            WindowSpecification? ws = null;
            Ident? windowName = null;
            m += (DBObject._Domain, Domain.Content);
            lp = LexDp();
            StartStdFunctionRefs();
            switch (tok)
            {
                case Qlx.ABS:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        val = ParseSqlValue(m+(DBObject._Domain,Domain.UnionNumeric));
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
                case Qlx.ANY: goto case Qlx.COUNT;
                case Qlx.AVG: goto case Qlx.COUNT;
                case Qlx.CARDINALITY:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        val = ParseSqlValue(m+(DBObject._Domain,Domain.Collection));
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
                case Qlx.CAST:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        val = ParseSqlValue(m);
                        Mustbe(Qlx.AS);
                        op1 = (QlValue)cx.Add(new SqlTypeExpr(new Ident("",cx.GetUid()), ParseDataType()));
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
                case Qlx.CEIL: goto case Qlx.ABS;
                case Qlx.CEILING: goto case Qlx.ABS;
                case Qlx.CHAR_LENGTH:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        val = ParseSqlValue(m+(DBObject._Domain,Domain.Char));
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
                case Qlx.CHARACTER_LENGTH: goto case Qlx.CHAR_LENGTH;
                case Qlx.COALESCE:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        op1 = ParseSqlValue(m);
                        Mustbe(Qlx.COMMA);
                        op2 = ParseSqlValue(m);
                        while (tok == Qlx.COMMA)
                        {
                            Next();
                            op1 = new SqlCoalesce(LexLp(),LexDp(), cx, op1, op2);
                            op2 = ParseSqlValue(m);
                        }
                        Mustbe(Qlx.RPAREN);
                        return (QlValue)cx.Add(new SqlCoalesce(LexLp(), lp, cx, op1, op2));
                    }
                case Qlx.COLLECT: goto case Qlx.COUNT;
#if OLAP
                case Sqlx.CORR: goto case Sqlx.COVAR_POP;
#endif
                case Qlx.COUNT: // actually a special case: but deal with all ident-arg aggregates here
                    {
                        kind = tok;
                        mod = Qlx.NO; // harmless default value
                        Next();
                        Mustbe(Qlx.LPAREN);
                        if (kind == Qlx.COUNT && tok == Qlx.TIMES)
                        {
                            val = (QlValue)cx.Add(new SqlLiteral(LexDp(), new TInt(1L))
                                + (ObInfo.Name, "*"));
                            Next();
                            mod = Qlx.TIMES;
                        }
                        else
                        {
                            if (tok == Qlx.ALL)
                                Next();
                            else if (tok == Qlx.DISTINCT)
                            {
                                mod = tok;
                                Next();
                            }
                            val = ParseSqlValue(m);
                        }
                        Mustbe(Qlx.RPAREN);
                        if (tok == Qlx.FILTER)
                        {
                            Next();
                            Mustbe(Qlx.LPAREN); // Function syntax here
                            filter = ParseWhereClause(m);
                            Mustbe(Qlx.RPAREN);
                        }
                        if (Match(Qlx.OVER) && (bool)(m[NestedStatement.WfOK]??false)) // extension to GQL v1
                        {
                            Next();
                            if (tok == Qlx.Id)
                            {
                                windowName = new Ident(this);
                                Next();
                            }
                            else
                            {
                                ws = ParseWindowSpecificationDetails(m);
                                ws += (ObInfo.Name, "U" + DBObject.Uid(cx.GetUid()));
                            }
                        }
                        var mf = BTree<long, object>.Empty;
                        if (filter != null && filter != CTree<long, bool>.Empty)
                            mf += (SqlFunction.Filter, filter);
                        if (ws != null)
                            mf += (SqlFunction.Window, ws.defpos);
                        if (windowName is not null)
                            mf += (SqlFunction.WindowId, windowName);
                        var sf = new SqlFunction(LexLp(),lp, cx, kind, val, op1, op2, mod, mf);
                        return (QlValue)cx.Add(sf);
                    }
#if OLAP
                case Sqlx.COVAR_POP:
                    {
                        QuerySpecification se = cx as QuerySpecification;
                        if (se != null)
                            se.aggregates = true;
                        kind = tok;
                        Next();
                        Mustbe(Sqlx.LPAREN);
                        op1 = ParseSqlValue(tp);
                        Mustbe(Sqlx.COMMA);
                        op2 = ParseSqlValue(tp);
                        Mustbe(Sqlx.RPAREN);
                        break;
                    }
                case Sqlx.COVAR_SAMP: goto case Sqlx.COVAR_POP;
                case Sqlx.CUME_DIST: goto case Sqlx.RANK;
#endif
                case Qlx.CURRENT: // OF cursor --- delete positioned and update positioned
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.OF);
                        val = (QlValue?)cx.Get(ParseIdentChain(false).Item1, xp);
                        break;
                    }
#if OLAP
                case Sqlx.DENSE_RANK: goto case Sqlx.RANK;
#endif
                case Qlx.ELEMENT: goto case Qlx.CARDINALITY;
                case Qlx.ELEMENTID:
                    {
                        var ov = lxr.val;
                        kind = tok;
                        Next();
                        if (tok == Qlx.LPAREN)
                            Next();
                        else
                        {
                            tok = lxr.PushBack(Qlx.Id);
                            lxr.val = ov;
                            return (QlValue)cx.Add(ParseVarOrColumn(m));
                        }
                        val = ParseSqlValue(m);
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
                case Qlx.EVERY: goto case Qlx.COUNT;
                case Qlx.EXP: goto case Qlx.ABS;
                case Qlx.EXTRACT:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        mod = tok;
                        Mustbe(Qlx.YEAR, Qlx.MONTH, Qlx.DAY, Qlx.HOUR, Qlx.MINUTE, Qlx.SECOND);
                        Mustbe(Qlx.FROM);
                        val = ParseSqlValue(m+(DBObject._Domain, Domain.UnionDate));
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
                case Qlx.FLOOR: goto case Qlx.ABS;
                case Qlx.FROM:
                case Qlx.TO:
                case Qlx.WITH:
                    {
                        kind = tok;
                        var tb = cx._Ob((long)(m[TableColumn._Table] ?? -1L)) as Table ?? Domain.TableType;
                        if (tb.names.Contains(tok.ToString()))
                        {
                            lxr.val = new TChar(tok.ToString());
                            lxr.tok = Qlx.Id;
                            tok = Qlx.Id;
                            return ParseVarOrColumn(new BTree<long, object>(DBObject._Domain, tb));
                        }
                        break;
                    }
                case Qlx.FUSION: goto case Qlx.COUNT;
                case Qlx.GROUPING:
                    {
                        Next();
                        return (QlValue)cx.Add(new ColumnFunction(lp, ParseIDList()));
                    }
                case Qlx.INTERSECT: goto case Qlx.COUNT;
                case Qlx.LABELS: goto case Qlx.ELEMENTID;
                case Qlx.LN: goto case Qlx.ABS;
                case Qlx.LOWER: goto case Qlx.SUBSTRING;
                case Qlx.MAX:
                case Qlx.MIN:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        val = ParseSqlValue(m+(DBObject._Domain, Domain.Comparable));
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
                case Qlx.MOD: goto case Qlx.NULLIF;
                case Qlx.NULLIF:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        op1 = ParseSqlValue(m);
                        Mustbe(Qlx.COMMA);
                        op2 = ParseSqlValue(m+(DBObject._Domain,op1.domain));
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
#if SIMILAR
                case Sqlx.OCCURRENCES_REGEX:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Sqlx.LPAREN);
                        var pat = ParseSqlValue(Domain.Char.defpos);
                        SqlValue flg = null;
                        if (Match(Sqlx.FLAG))
                        {
                            Next();
                            flg = ParseSqlValue(Domain.Char.defpos);
                        }
                        op1 = new RegularExpression(cx, pat, flg, null);
                        Mustbe(Sqlx.IN);
                        val = ParseSqlValue();
                        var rep = new RegularExpressionParameters(cx);
                        if (Match(Sqlx.FROM))
                        {
                            Next();
                            rep.startPos = ParseSqlValue(Domain.Int.defpos);
                        }
                        if (Match(Sqlx.CHARACTERS, Sqlx.OCTETS))
                        {
                            rep.units = tok;
                            Next();
                        }
                        op2 = rep;
                        Mustbe(Sqlx.RPAREN);
                        break;
                    }
#endif
                case Qlx.OCTET_LENGTH: goto case Qlx.CHAR_LENGTH;
                case Qlx.OF:
                    {
                        kind = tok;
                        Next();
                        TChar n;
                        var ns = new TList(Domain.Char); // happens to be suitable
                        while (tok != Qlx.RPAREN)
                        {
                            Next();
                            n = lxr.val as TChar ?? throw new DBException("42000", "OF");
                            ns += n;
                            Mustbe(Qlx.Id);
                        }
                        Mustbe(Qlx.RPAREN);
                        val = (QlValue)cx.Add(new SqlLiteral(cx.GetUid(), ns));
                        break;
                    }
                case Qlx.PARTITION:
                    {
                        kind = tok;
                        Next();
                        break;
                    }
#if OLAP
                case Sqlx.PERCENT_RANK: goto case Sqlx.RANK;
                case Sqlx.PERCENTILE_CONT:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Sqlx.LPAREN);
                        op1 = ParseSqlValue(Domain.UnionNumeric.defpos);
                        Mustbe(Sqlx.RPAREN);
                        WindowSpecification ws = ParseWithinGroupSpecification();
                        window = ws;
                        if (ws.order == null || ws.partition == ws.order.Length)
                            throw new DBException("42128").Mix();
                        var oi = ws.order[ws.partition];
                        val = oi.what;
                        ws.name = tr.local.genuid(0);
                        break;
                    }
                case Sqlx.PERCENTILE_DISC: goto case Sqlx.PERCENTILE_CONT;
#endif
                case Qlx.REF:
                    {
                        kind = tok;
                        Next();
                        if (tok == Qlx.LPAREN)
                        {
                            Next();
                            op1 = ParseSqlValue(m+(DBObject._Domain,Domain.Int));
                            Mustbe(Qlx.IN);
                            op2 = ParseSqlValue(m);
                            Mustbe(Qlx.RPAREN);
                        }
                        break;
                    }
#if OLAP
                case Sqlx.POSITION_REGEX:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Sqlx.LPAREN);
                        mod = Sqlx.AFTER;
                        if (Match(Sqlx.START, Sqlx.AFTER))
                            mod = tok;
                        var pat = ParseSqlValue(Domain.Char.defpos);
                        SqlValue flg = null;
                        if (Match(Sqlx.FLAG))
                        {
                            Next();
                            flg = ParseSqlValue(Domain.Char.defpos);
                        }
                        op1 = new RegularExpression(cx, pat, flg, null);
                        Mustbe(Sqlx.IN);
                        val = ParseSqlValue(rt);
                        var rep = new RegularExpressionParameters(cx);
                        if (Match(Sqlx.WITH))
                        {
                            Next();
                            rep.with = ParseSqlValue(Domain.Int.defpos);
                        }
                        if (Match(Sqlx.FROM))
                        {
                            Next();
                            rep.startPos = ParseSqlValue(Domain.Int.defpos);
                        }
                        if (Match(Sqlx.CHARACTERS, Sqlx.OCTETS))
                        {
                            rep.units = tok;
                            Next();
                        }
                        if (Match(Sqlx.OCCURRENCE))
                        {
                            Next();
                            rep.occurrence = ParseSqlValue(Domain.Int.defpos);
                        }
                        if (Match(Sqlx.GROUP))
                        {
                            Next();
                            rep.group = ParseSqlValue(Domain.Char.defpos);
                        }
                        Mustbe(Sqlx.RPAREN);
                        op2 = rep;
                        break;
                    }
#endif
                case Qlx.POWER: goto case Qlx.MOD;
                case Qlx.RANK: goto case Qlx.ROW_NUMBER;
                case Qlx.RECORD:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        op1 = ParseSqlValue(m+(DBObject._Domain,Domain.Char));
                        Mustbe(Qlx.COMMA);
                        val = ParseSqlValue(m+(DBObject._Domain, Domain.Int));
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
#if OLAP
                case Sqlx.REGR_COUNT: goto case Sqlx.COVAR_POP;
                case Sqlx.REGR_AVGX: goto case Sqlx.COVAR_POP;
                case Sqlx.REGR_AVGY: goto case Sqlx.COVAR_POP;
                case Sqlx.REGR_INTERCEPT: goto case Sqlx.COVAR_POP;
                case Sqlx.REGR_R2: goto case Sqlx.COVAR_POP;
                case Sqlx.REGR_SLOPE: goto case Sqlx.COVAR_POP;
                case Sqlx.REGR_SXX: goto case Sqlx.COVAR_POP;
                case Sqlx.REGR_SXY: goto case Sqlx.COVAR_POP;
                case Sqlx.REGR_SYY: goto case Sqlx.COVAR_POP;
#endif
                case Qlx.ROW_NUMBER:
                    {
                        kind = tok;
                        Next();
                        lp = LexDp();
                        Mustbe(Qlx.LPAREN);
                        if (tok == Qlx.RPAREN)
                        {
                            Next();
                            Mustbe(Qlx.OVER);
                            if (tok == Qlx.Id)
                            {
                                windowName = new Ident(this);
                                Next();
                            }
                            else
                            {
                                ws = ParseWindowSpecificationDetails(BTree<long,object>.Empty);
                                ws += (ObInfo.Name, "U" + cx.db.uid);
                            }
                            var mf = BTree<long, object>.Empty;
                            if (filter != null)
                                mf += (SqlFunction.Filter, filter);
                            if (ws != null)
                                mf += (SqlFunction.Window, ws.defpos);
                            if (windowName != null)
                                mf += (SqlFunction.WindowId, windowName);
                            return (QlValue)cx.Add(new SqlFunction(LexLp(),lp, cx, kind, val, op1, op2, mod, mf));
                        }
                        var v = new CList<long>(cx.Add(ParseSqlValue(m)).defpos);
                        for (var i = 1; tok == Qlx.COMMA; i++)
                        {
                            Next();
                            v += ParseSqlValue(m).defpos;
                        }
                        Mustbe(Qlx.RPAREN);
                        val = new SqlRow(LexDp(), cx, xp, v);
                        var f = new SqlFunction(LexLp(), lp, cx, kind, val, op1, op2, mod, BTree<long, object>.Empty
                            + (SqlFunction.Window, ParseWithinGroupSpecification().defpos)
                            + (SqlFunction.WindowId, "U" + cx.db.uid));
                        return (QlValue)cx.Add(f);
                    }
                case Qlx.ROWS: // Pyrrho (what is this?)
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        if (Match(Qlx.TIMES))
                        {
                            mod = Qlx.TIMES;
                            Next();
                        }
                        else
                            val = ParseSqlValue(m+(DBObject._Domain,Domain.Int));
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
                case Qlx.SOME: goto case Qlx.COUNT;
                case Qlx.DESCRIBE:
                case Qlx.SPECIFICTYPE:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        Mustbe(Qlx.RPAREN);
                        return (QlValue)cx.Add(new SqlFunction(LexLp(), lp, cx, kind, null, null, null, Qlx.NO));
                    }
                case Qlx.SQRT: goto case Qlx.ABS;
                case Qlx.STDDEV_POP: goto case Qlx.COUNT;
                case Qlx.STDDEV_SAMP: goto case Qlx.COUNT;
                case Qlx.SUBSTRING:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        val = ParseSqlValue(m+(DBObject._Domain, Domain.Char));
                        if (kind == Qlx.SUBSTRING)
                        {
#if SIMILAR
                            if (Match(Sqlx.SIMILAR))
                            {
                                mod = Sqlx.REGULAR_EXPRESSION;
                                Next();
                                var re = ParseSqlValue();
                                Mustbe(Sqlx.ESCAPE);
                                op1 = new RegularExpression(cx, re, null, ParseSqlValue());
                            }
                            else
#endif
                            {
                                Mustbe(Qlx.FROM);
                                op1 = ParseSqlValue(m+(DBObject._Domain, Domain.Int));
                                if (tok == Qlx.FOR)
                                {
                                    Next();
                                    op2 = ParseSqlValue(m+(DBObject._Domain, Domain.Int));
                                }
                            }
                        }
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
#if SIMILAR
                case Sqlx.SUBSTRING_REGEX:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Sqlx.LPAREN);
                        var pat = ParseSqlValue(Domain.Char.defpos);
                        SqlValue flg = null;
                        if (Match(Sqlx.FLAG))
                        {
                            Next();
                            flg = ParseSqlValue(Domain.Char.defpos);
                        }
                        op1 = new RegularExpression(cx, pat, flg, null);
                        Mustbe(Sqlx.IN);
                        val = ParseSqlValue(Domain.Char.defpos);
                        var rep = new RegularExpressionParameters(cx);
                        if (Match(Sqlx.FROM))
                        {
                            Next();
                            rep.startPos = ParseSqlValue(Domain.Int.defpos);
                        }
                        if (Match(Sqlx.CHARACTERS,Sqlx.OCTETS))
                        {
                            rep.units = tok;
                            Next();
                        }
                        if (Match(Sqlx.OCCURRENCE))
                        {
                            Next();
                            rep.occurrence = ParseSqlValue(Domain.Int.defpos);
                        }
                        if (Match(Sqlx.GROUP))
                        {
                            Next();
                            rep.group = ParseSqlValue(Domain.Int.defpos);
                        }
                        op2 = rep;
                        break;
                    }
#endif
                case Qlx.SUM: goto case Qlx.COUNT;
#if SIMILAR
                case Sqlx.TRANSLATE_REGEX:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Sqlx.LPAREN);
                        var pat = ParseSqlValue();
                        SqlValue flg = null;
                        if (Match(Sqlx.FLAG))
                        {
                            Next();
                            flg = ParseSqlValue(Domain.Char.defpos);
                        }
                        op1 = new RegularExpression(cx, pat, flg, null);
                        Mustbe(Sqlx.IN);
                        val = ParseSqlValue(t);
                        var rep = new RegularExpressionParameters(cx);
                        if (Match(Sqlx.WITH))
                        {
                            Next();
                            rep.with = ParseSqlValueDomain.Char.defpos();
                        }
                        if (Match(Sqlx.FROM))
                        {
                            Next();
                            rep.startPos = ParseSqlValue(Domain.Int.defpos);
                        }
                        if (Match(Sqlx.OCCURRENCE))
                        {
                            Next();
                            if (tok == Sqlx.ALL)
                            {
                                Next();
                                rep.all = true;
                            }
                            else
                                rep.occurrence = ParseSqlValue(Domain.Int.defpos);
                        }
                        op2 = rep;
                        break;
                    }
#endif
                case Qlx.TRIM:
                    {
                        kind = tok;
                        Next();
                        Mustbe(Qlx.LPAREN);
                        if (Match(Qlx.LEADING, Qlx.TRAILING, Qlx.BOTH))
                        {
                            mod = tok;
                            Next();
                        }
                        val = ParseSqlValue(m+(DBObject._Domain,Domain.Char));
                        if (tok == Qlx.FROM)
                        {
                            Next();
                            op1 = val; // trim character
                            val = ParseSqlValue(m+(DBObject._Domain, Domain.Char));
                        }
                        Mustbe(Qlx.RPAREN);
                        break;
                    }
                case Qlx.TYPE: goto case Qlx.ELEMENTID;
                case Qlx.UNNEST: goto case Qlx.CARDINALITY;
                case Qlx.UPPER: goto case Qlx.SUBSTRING;
#if OLAP
                case Sqlx.VAR_POP: goto case Sqlx.COUNT;
                case Sqlx.VAR_SAMP: goto case Sqlx.COUNT;
#endif
                case Qlx.VECTOR:
                    kind = tok;
                    Next();
                    Mustbe(Qlx.LPAREN);
                    val = ParseSqlValue(m+(DBObject._Domain,Domain.Char));
                    if (Match(Qlx.COMMA))
                    {
                        Next();
                        op1 = ParseSqlValue(m+(DBObject._Domain, Domain.Int));
                        if (Match(Qlx.COMMA))
                        {
                            Next();
                            op2 = (QlValue)cx.Add(new SqlTypeExpr(new Ident("", cx.GetUid()), ParseDataType()));
                        }
                    }
                    Mustbe(Qlx.RPAREN);
                    break;
                case Qlx.VECTOR_DIMENSION_COUNT:
                    kind = tok;
                    Next();
                    Mustbe(Qlx.LPAREN);
                    val = ParseSqlValue(m+(DBObject._Domain, Domain.Vector));
                    Mustbe(Qlx.RPAREN);
                    break;
                case Qlx.VECTOR_DISTANCE:
                    kind = tok;
                    Next();
                    Mustbe(Qlx.LPAREN);
                    val = ParseSqlValue(m+(DBObject._Domain, Domain.Vector));
                    Mustbe(Qlx.COMMA);
                    op1 = ParseSqlValue(m+(DBObject._Domain, Domain.Vector));
                    Mustbe(Qlx.COMMA);
                    mod = Mustbe(Qlx.EUCLIDEAN, Qlx.EUCLIDEAN_SQUARED, Qlx.MANHATTAN, 
                        Qlx.COSINE, Qlx.DOT, Qlx.HAMMING);
                    Mustbe(Qlx.RPAREN);
                    break;
                case Qlx.VECTOR_NORM:
                    kind = tok;
                    Next();
                    Mustbe(Qlx.LPAREN);
                    val = ParseSqlValue(m+(DBObject._Domain, Domain.Vector));
                    Mustbe(Qlx.COMMA);
                    mod = Mustbe(Qlx.EUCLIDEAN, Qlx.MANHATTAN);
                    Mustbe(Qlx.RPAREN);
                    break;
                case Qlx.VECTOR_SERIALIZE:
                    kind = tok;
                    Next();
                    Mustbe(Qlx.LPAREN);
                    val = ParseSqlValue(m+(DBObject._Domain, Domain.Vector));
                    Mustbe(Qlx.RPAREN);
                    if (Match(Qlx.RETURNING))
                    {
                        Next();
                        op1 = (QlValue)cx.Add(new SqlTypeExpr(new Ident("", cx.GetUid()), ParseDataType()));
                    }
                    break;
                case Qlx.VERSIONING:
                    kind = tok;
                    Next();
                    break;
                default:
                    if (ParseProcedureCall(m) is not CallStatement sc || cx.obs[sc.call] is not SqlProcedureCall ca)
                      throw new DBException("42000", "Call");
                    return ca;
            }
            return (QlValue)cx.Add(new SqlFunction(LexLp(), lp, cx, kind, val, op1, op2, mod));
        }

        /// <summary>
        /// WithinGroup = WITHIN GROUP '(' OrderByClause ')' .
        /// </summary>
        /// <returns>A WindowSpecification</returns>
        WindowSpecification ParseWithinGroupSpecification()
        {
            WindowSpecification r = new(LexDp());
            Mustbe(Qlx.WITHIN);
            Mustbe(Qlx.GROUP);
            Mustbe(Qlx.LPAREN);
            if (r.order != Domain.Row)
                r += (cx, WindowSpecification.Order, 
                    ParseOrderClause(new BTree<long,object>(DBObject._Domain,r.order)));
            Mustbe(Qlx.RPAREN);
            return r;
        }
        /// <summary>
		/// WindowDetails = [Window_id] [ PartitionClause] [ OrderByClause ] [ WindowFrame ] .
		/// PartitionClause =  PARTITION BY  OrdinaryGroup .
		/// WindowFrame = (ROWS|RANGE) (WindowStart|WindowBetween) [ Exclusion ] .
		/// WindowStart = ((TypedValue | UNBOUNDED) PRECEDING) | (CURRENT ROW) .
		/// WindowBetween = BETWEEN WindowBound AND WindowBound .
        /// </summary>
        /// <returns>The WindowSpecification</returns>
		WindowSpecification ParseWindowSpecificationDetails(BTree<long,object> m)
        {
            Mustbe(Qlx.LPAREN);
            WindowSpecification w = new(LexDp());
            Match(Qlx.PARTITION,Qlx.ROWS,Qlx.RANGE);
            if (tok == Qlx.Id)
            {
                w += (WindowSpecification.OrderWindow, lxr.val.ToString());
                Next();
            }
            var dm = Domain.Row;
            if (Match(Qlx.PARTITION))
            {
                Next();
                Mustbe(Qlx.BY);
                dm = (Domain)dm.Relocate(cx.GetUid());
                var rs = dm.representation;
                var rt = dm.rowType;
                var d = 1;
                for (var b = ParseSqlValueList(m).First(); b != null; b = b.Next())
                    if (b.value() is long p && cx._Dom(p) is Domain dp)
                    {
                        rt += ((int)rt.Count, p); 
                        rs += (p, dp);
                        d = Math.Max(d, dp.depth + 1);
                    }
                dm = dm + (Domain.RowType, rt) + (Domain.Representation, rs) + (DBObject._Depth, d);
                w += (cx, WindowSpecification.PartitionType, dm);
            }
            if (tok == Qlx.ORDER)
            {
                var oi = ParseOrderClause(m + (DBObject._Domain,dm));
                oi = (Domain)cx.Add(oi);
                w += (cx, WindowSpecification.Order, oi);
            }
            if (Match(Qlx.ROWS, Qlx.RANGE))
            {
                w += (WindowSpecification.Units, tok);
                Next();
                if (tok == Qlx.BETWEEN)
                {
                    Next();
                    w += (WindowSpecification._Low, ParseWindowBound());
                    Mustbe(Qlx.AND);
                    w += (WindowSpecification._High, ParseWindowBound());
                }
                else
                    w += (WindowSpecification._Low, ParseWindowBound());
                if (Match(Qlx.EXCLUDE))
                {
                    Next();
                    if (Match(Qlx.CURRENT))
                    {
                        w += (WindowSpecification.Exclude, tok);
                        Next();
                        Mustbe(Qlx.ROW);
                    }
                    else if (Match(Qlx.TIES))
                    {
                        w += (WindowSpecification.Exclude, Qlx.EQL);
                        Next();
                    }
                    else if (Match(Qlx.NO))
                    {
                        Next();
                        Mustbe(Qlx.OTHERS);
                    }
                    else
                    {
                        w += (WindowSpecification.Exclude, tok);
                        Mustbe(Qlx.GROUP);
                    }
                }
            }
            Mustbe(Qlx.RPAREN);
            cx.Add(w);
            return w;
        }
        /// <summary>
		/// WindowBound = WindowStart | ((TypedValue | UNBOUNDED) FOLLOWING ) .
        /// </summary>
        /// <returns>The WindowBound</returns>
        WindowBound ParseWindowBound()
        {
            bool prec = false, unbd = true;
            TypedValue d = TNull.Value;
            if (Match(Qlx.CURRENT))
            {
                Next();
                Mustbe(Qlx.ROW);
                return new WindowBound();
            }
            if (Match(Qlx.UNBOUNDED))
                Next();
            else if (tok == Qlx.INTERVAL)
            {
                Next();
                var o = lxr.val;
                var lp = LexDp();
                Mustbe(Qlx.CHAR);
                Domain di = ParseIntervalType();
                d = di.Parse(new Scanner(lp, o.ToString().ToCharArray(), 0, cx));
                unbd = false;
            }
            else
            {
                d = lxr.val;
                Mustbe(Qlx.INTEGERLITERAL, Qlx.NUMERICLITERAL);
                unbd = false;
            }
            if (Match(Qlx.PRECEDING))
            {
                Next();
                prec = true;
            }
            else
                Mustbe(Qlx.FOLLOWING);
            if (unbd)
                return new WindowBound() + (WindowBound.Preceding, prec);
            return new WindowBound() + (WindowBound.Preceding, prec) + (WindowBound.Distance, d);
        }
        /// <summary>
        /// For the REST service there may be an explicit procedure call
        /// </summary>
        /// <param name="sql">a call statement to parse</param>
        /// <returns>the CallStatement</returns>
        internal CallStatement ParseProcedureCall(string sql)
        {
            lxr = new Lexer(cx, sql);
            tok = lxr.tok;
            if (LexDp() > Transaction.TransPos)  // if sce is uncommitted, we need to make space above nextIid
                cx.db += (Database.NextId, cx.db.nextId + sql.Length); // not really needed here
            var n = new Ident(this);
            Mustbe(Qlx.Id);
            var ps = CList<long>.Empty;
            var lp = LexDp();
            if (tok == Qlx.LPAREN)
            {
                Next();
                ps = ParseSqlValueList(BTree<long,object>.Empty);
            }
            var arity = cx.db.Signature(cx,ps);
            Mustbe(Qlx.RPAREN);
            var pp = cx.role.procedures[n.ident]?[arity] ?? -1;
            var pr = cx._Ob(pp) as Procedure
                ?? throw new DBException("42108", n).Mix();
            var fc = new SqlProcedureCall(cx.GetUid(), cx, pr, ps);
            cx.Add(fc);
            return (CallStatement)cx.Add(new CallStatement(lp, fc));
        }
        /// <summary>
		/// UserFunctionCall = Id '(' [  TypedValue {','  TypedValue}] ')' .
        /// </summary>
        /// <returns>the Executable</returns>
        Executable ParseProcedureCall(BTree<long, object> m)
        {
            var id = new Ident(this);
            Mustbe(Qlx.Id);
            Mustbe(Qlx.LPAREN);
            var ps = (tok==Qlx.RPAREN)?CList<long>.Empty:ParseSqlValueList(m);
            var a = cx.db.Signature(cx, ps);
            Mustbe(Qlx.RPAREN);
            Procedure pr;
            if (cx.role.procedures[id.ident]?[a] is long pp &&
                cx._Ob(pp) is Procedure pa)
                pr = pa;
            else
            {
                var ar = CList<Domain>.Empty;
                for (var b = a.First(); b != null; b = b.Next())
                    ar += (b.value()?.kind == Qlx.NUMERIC) ? Domain.Real : b.value();
                if (cx.role.procedures[id.ident]?[ar] is long pq
                    && cx._Ob(pq) is Procedure pb)
                    pr = pb;
                else
                    throw new DBException("42108", id.ident).Mix();
            }
            var fc = new SqlProcedureCall(cx.GetUid(), cx, pr, ps);
            cx.Add(fc);
            return (Executable)cx.Add(new CallStatement(id.uid, fc));
        }
        /// <summary>
        /// Parse a tree of Sql values
        /// </summary>
        /// <param name="t">the expected object type</param>
        /// <returns>the List of QlValue</returns>
        CList<long> ParseSqlValueList(BTree<long, object> m)
        {
            var xp = m[DBObject._Domain] as Domain ?? Domain.Content;
            var ql = m.Contains(QueryList); // cx.names can grow as we traverse the list
            var r = CList<long>.Empty;
            Domain ei;
            var on = cx.names;
            switch (xp.kind)
            {
                case Qlx.ARRAY:
                case Qlx.SET:
                case Qlx.MULTISET:
                case Qlx.LIST:
                    ei = xp.elType ?? throw new PEException("PE50710");
                    break;
                case Qlx.CONTENT:
                    for (; ; )
                    {
                        var v = ParseSqlValue(m);
                        cx.Add(v);
                        r += v.defpos;
                        if (tok == Qlx.COMMA)
                        {
                            if (!ql) cx.names = on; // name environment for each item needs to be the same
                            Next();
                        }
                        else break;
                    }
                    return r;
                default:
                    ei = xp;
                    break;
            }
            for (; ; )
            {
                var v = (ei.Length > 0 && xp is not UDType) ?
                    ParseSqlRow(m+(DBObject._Domain,ei)) :
                    ParseSqlValue(m+(DBObject._Domain,ei));
                cx.Add(v);
                if (tok == Qlx.AS)
                {
                    Next();
                    var d = ParseDataType();
                    v = new SqlTreatExpr(LexDp(), v, d); //.Needs(v);
                    cx.Add(v);
                }
                r += v.defpos;
                if (tok == Qlx.COMMA)
                    Next();
                else
                    break;
            }
            return r;
        }
        public SqlRow ParseSqlRow(BTree<long, object> m)
        {
            var xp = (m[DBObject._Domain] as Domain) ?? Domain.Row;
            var llp = LexDp();
            Mustbe(Qlx.LPAREN);
            var lk = CList<long>.Empty;
            var i = 0;
            var ts = xp as TableRowSet;
            for (var b = xp.rowType.First(); b != null && i < xp.rowType.Count
                && (xp.display==0||i<xp.display); b = b.Next(), i++)
                if (b.value() is long p && xp.representation[p] is Domain dt)
                {
                    if (cx.db.objects[ts?.sRowType[b.key()] ?? -1L] is TableColumn c && c.hide)
                        continue;
                    if (i > 0)
                        Mustbe(Qlx.COMMA);
                    if (ts is TableRowSet)
                        m += (RowSet.Target, ts.target);
                    var v = ParseSqlValue(m+(DBObject._Domain,dt)+(DBObject.Defpos,p));
                    cx.Add(v);
                    lk += v.defpos;
                }
            Mustbe(Qlx.RPAREN);
            return (SqlRow)cx.Add(new SqlRow(llp, cx, xp, lk));
        }
        /// <summary>
        /// Parse an SqlRow
        /// </summary>
        /// <param name="db">the database</param>
        /// <param name="sql">The string to parse</param>
        /// <param name="result">the expected object type</param>
        /// <returns>the SqlRow</returns>
        public QlValue ParseSqlValueList(string sql, BTree<long, object> m)
        {
            lxr = new Lexer(cx, sql);
            tok = lxr.tok;
            if (tok == Qlx.LPAREN)
                return ParseSqlRow(m);
            return ParseSqlValueEntry(m);
        }
        /// <summary>
        /// Get a document item for ParseGraphExp.
        /// caseSensitive is a connection option for JavaScript users
        /// </summary>
        /// <param name="lb">The label for the item</param>
        /// <returns>(ColRef,Value)</returns>
        (Ident, QlValue) GetDocItem(long pa,Domain lb,bool sch=false)
        {
            if (!Match(Qlx.Id))
                throw new DBException("42161", "Identifier", lxr.val);
            Ident k = new(this);
            var ns = lb?.names??Names.Empty;
            if (lxr.caseSensitive && k.ident == "id")
                k = new Ident("ID", k.uid);
            if (!cx.Known(k.ident))
            {
                cx.bindings += (k.uid, Domain.Null);
                cx.names += (k.ident, (k.lp,k.uid));
            }
            var tc = cx._Ob(ns[k.ident].Item2) as TableColumn;
            var xd = tc?.domain ?? Domain.Content;
            Mustbe(Qlx.Id);
            lxr.docValue = true;
            Mustbe(Qlx.COLON,Qlx.DOUBLECOLON,Qlx.TYPED); // GQL extra options
            if (sch)
                return (k, (QlValue)cx.Add(new SqlLiteral(k.uid, ParseDataType())));
            Ident q = new(lxr.val.ToString(), LexDp()); // capture instance reference
            QlValue? r = null;
            if (tok==Qlx.Id && cx.obs[cx.names[q.ident].Item2] is GqlNode n 
                && n.domain.defpos > 0)
            {
                r = n;
                Next();
            }
            if (tok == Qlx.Id && !cx.Known(q.ident) && q.uid >= Transaction.Analysing)
            {
                cx.bindings += (q.uid, Domain.Null);
                cx.names += (q.ident,(q.lp, q.uid));
                if (cx.Lookup(q.ident) is QlValue qi)
                {
                    q = new(q.ident, qi.defpos);
                    r = qi;
                }
                r = new QlValue(q, BList<Ident>.Empty, cx, xd);
                Next();
            } 
            lxr.docValue = false;
            if (lxr.tgs[lxr.Rowid - q.ident.Length]?.type.HasFlag(TGParam.Type.Group) == true)
            {
                xd = new Domain(-1L, Qlx.ARRAY, xd);
                if (r is not null)
                {
                    r += (DBObject._Domain, xd);
                    cx.Add(r);
                }
            }
            var eq = (lxr.val is TChar ec) ? ec.value : q.ident;
            if (lxr.caseSensitive && eq == "localDateTime") // allow JavaScript pseudos
            {
                Next();
                Mustbe(Qlx.LPAREN);
                Ident tv = new(this);
                if (Domain.Timestamp.Parse(0, tv.ident, cx) is not TDateTime v)
                    throw new DBException("42161", "Timestamp");
                Next();
                Mustbe(Qlx.RPAREN);
                return (q, (QlValue)cx.Add(new SqlLiteral(q.uid, v)));
            }
            if (lxr.caseSensitive && eq == "date")
            {
                Next();
                Mustbe(Qlx.LPAREN);
                Ident tv = new(this);
                if (Domain.Date.Parse(0, tv.ident, cx) is not TDateTime v)
                    throw new DBException("42161", "Date");
                Next();
                Mustbe(Qlx.RPAREN);
                return (q, (QlValue)cx.Add(new SqlLiteral(q.uid, v)));
            }
            if (lxr.caseSensitive && eq == "toInteger") // allow JavaScript cast
            {
                Next();
                Mustbe(Qlx.LPAREN);
                if (lxr.val is not TInt v)
                    throw new DBException("42161", "Integer");
                Next();
                Mustbe(Qlx.RPAREN);
                return (q, (QlValue)cx.Add(new SqlLiteral(q.uid, v)));
            }
            if (tok == Qlx.Id && !cx.Known(eq))
            {
                var vv = new SqlField(q.uid, q.ident, -1, -1L, xd, pa);
                cx.Add(vv);
                cx.names += (q.ident, (q.lp,q.uid));
                if (cx.parsingGQL!=Context.ParsingGQL.No && !cx.anames.Contains(q.ident))
                    lxr.tgs += (q.uid, new TGParam(q.uid, q.ident, xd, lxr.tgg | TGParam.Type.Value, pa));
            }
            var dm = (lb is TableRowSet ts && cx._Ob(ts.target) is Table lt) ? xd
                : (lb.representation[ns[k.ident].Item2] ?? Domain.Content); 
            r ??= ParseSqlValue(new BTree<long,object>(DBObject._Domain,dm));
            return (k, (QlValue)cx.Add(r));

        }
        /// <summary>
        /// Parse a document array
        /// </summary>
        /// <returns>the SqlDocArray</returns>
        public QlValue ParseSqlDocArray()
        {
            var dp = LexDp();
            var v = new SqlRowArray(dp, BTree<long, object>.Empty);
            Next();
            if (tok != Qlx.RBRACK)
            {
                if (tok != Qlx.LPAREN)
                {
                    var ls = ParseSqlValueList(BTree<long,object>.Empty);
                    Mustbe(Qlx.RBRACK);
                    var xp = Domain.Content;
                    if (ls != CList<long>.Empty && cx.obs[ls[0]] is QlValue vl)
                        xp = new Domain(-1L, Qlx.LIST, vl.domain);
                    return (QlValue)cx.Add(new SqlValueList(dp, cx, xp, ls));
                }
                v += ParseSqlRow(BTree<long,object>.Empty);
            }
            while (tok == Qlx.COMMA)
            {
                Next();
                v += ParseSqlRow(BTree<long,object>.Empty);
            }
            Mustbe(Qlx.RBRACK);
            return (QlValue)cx.Add(v);
        }
    }
 }