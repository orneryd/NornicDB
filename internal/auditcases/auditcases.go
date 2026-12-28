// Package auditcases holds statements for the tests of the audit log, and reads
// what they have really changed from the store. What a line says about a change is
// compared with the store, never with a declaration beside the statement.
package auditcases

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"

	"github.com/orneryd/nornicdb/pkg/audit"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Promise says for one kind of change whether its line is on the disk before the
// answer, by default and where the store has a commit there before the answer.
// The table in docs/compliance/audit-logging.md says the same in words.
type Promise struct {
	Change          audit.Change
	Default, Strict bool
}

// Promises has one row for every kind.
var Promises = []Promise{
	{audit.Unclassified, true, true},
	{audit.NoChange, false, false},
	{audit.StatementsLogged, false, false},
	{audit.DataChange, false, true},
	{audit.AdministrationChange, true, true},
}

// Waits looks the promise up.
func Waits(change audit.Change, strict bool) bool {
	for _, promise := range Promises {
		if promise.Change == change {
			return promise.Default || strict && promise.Strict
		}
	}
	panic("a kind of change without a promise")
}

// Statements are run one after the other on one store. Several do nothing the
// second time, and some fail.
var Statements = []string{
	"RETURN 1 AS one",
	"CREATE (:AuditCase {id: 1})",
	"MATCH (n:AuditCase) RETURN n",
	"MATCH (n:AuditCase) SET n.v = 1",
	"MATCH (n:NoSuchCase) SET n.v = 1",
	"MERGE (:AuditCase {id: 2})",
	"MERGE (:AuditCase {id: 2})",
	"MATCH (a:AuditCase {id: 1}), (b:AuditCase {id: 2}) MERGE (a)-[:KNOWS]->(b)",
	"MATCH (a:AuditCase {id: 1}), (b:AuditCase {id: 2}) MERGE (a)-[:KNOWS]->(b)",
	"EXPLAIN CREATE (:AuditCase)",
	"PROFILE CREATE (:AuditCase {id: 3})",
	"MATCH (n:AuditCase {id: 3}) DETACH DELETE n",
	"MATCH (n:AuditCase {id: 3}) DETACH DELETE n",
	"CREATE (n:AuditCase {id: 4}) WITH n RETURN 1 / (n.id - 4) AS fails",
	"UNWIND [1, 2, 0] AS i CALL (i) { CREATE (:AuditBatch {v: 10 / i}) } IN TRANSACTIONS OF 1 ROW",
	"UNWIND [0, 1] AS i CALL (i) { CREATE (:AuditNoBatch {v: 10 / i}) } IN TRANSACTIONS OF 1 ROW",
	"no statement at all",

	"SHOW INDEXES",
	"CREATE INDEX audit_case IF NOT EXISTS FOR (n:AuditCase) ON (n.v)",
	"CREATE INDEX audit_case IF NOT EXISTS FOR (n:AuditCase) ON (n.v)",
	"DROP INDEX audit_case IF EXISTS",
	"DROP INDEX audit_case IF EXISTS",
	"CREATE CONSTRAINT audit_case_id IF NOT EXISTS FOR (n:AuditCase) REQUIRE n.id IS UNIQUE",
	"CREATE CONSTRAINT audit_case_id IF NOT EXISTS FOR (n:AuditCase) REQUIRE n.id IS UNIQUE",
	"DROP CONSTRAINT audit_case_id IF EXISTS",
	"CALL db.index.vector.createNodeIndex('audit_vectors', 'AuditCase', 'vector', 3, 'cosine')",
	"CALL db.index.vector.drop('audit_vectors')",
	"CALL db.index.fulltext.createNodeIndex('audit_words', ['AuditCase'], ['text'])",
	"CALL db.index.fulltext.drop('audit_words')",

	"CALL db.labels()",
	"CALL dbms.listConfig('nothing')",
	"CALL dbms.components()",
	"CALL no.such.procedure()",
	"CALL apoc.cypher.run('RETURN 1 AS one', {})",
	"CALL apoc.cypher.run('CREATE (:AuditDynamic) RETURN 1 AS one', {})",
	"CALL apoc.cypher.doIt('CREATE (:AuditDynamic)', {})",
	"CALL apoc.cypher.doIt('MATCH (n:NoSuchCase) SET n.v = 1', {})",
	"CALL apoc.periodic.iterate('UNWIND [1, 2] AS i RETURN i', 'CREATE (:AuditIterated {v: i})', {batchSize: 1})",
	"CALL apoc.periodic.iterate('UNWIND [] AS i RETURN i', 'CREATE (:AuditIterated {v: i})', {batchSize: 1})",

	"CALL apoc.embedding.status()",
	"CALL apoc.embedding.pause()",
	"CALL apoc.embedding.pause()",
	"CALL apoc.embedding.resume()",

	"CREATE PROCEDURE audit.writes() MODE WRITE AS CREATE (:AuditStored) RETURN 1 AS n",
	"CREATE PROCEDURE audit.reads() MODE READ AS MATCH (n:AuditStored) RETURN count(n) AS n",
	"CREATE PROCEDURE audit.indirect() MODE READ AS CALL apoc.cypher.run('CREATE (:AuditIndirect) RETURN 1 AS n', {}) YIELD value RETURN value.n AS n",
	"CREATE PROCEDURE audit.indirect() MODE READ AS RETURN 1 AS n",
	"CALL audit.writes()",
	"CALL audit.reads()",
	"CALL audit.indirect()",
	"CALL audit.indirect() YIELD n RETURN n",
	"CALL auditcases.omitted()",
	"CALL auditcases.other()",
	"CALL auditcases.declaredRead()",
	"CALL auditcases.ownContext()",
	"CALL auditcases.ownResult()",
	"CALL auditcases.nothing()",
	"CALL auditcases.writesAndFails()",
	"CALL apoc.cypher.run('CALL auditcases.omitted()', {})",
	"DROP PROCEDURE audit.writes",
	"DROP PROCEDURE audit.writes",

	"SHOW DATABASES",
	"CREATE DATABASE auditcase IF NOT EXISTS",
	"CREATE DATABASE auditcase IF NOT EXISTS",
	"CREATE ALIAS auditalias IF NOT EXISTS FOR DATABASE nornic",
	"CREATE ALIAS auditalias IF NOT EXISTS FOR DATABASE nornic",
	"DROP ALIAS auditalias IF EXISTS FOR DATABASE",
	"DROP DATABASE auditcase IF EXISTS",
	"DROP DATABASE auditcase IF EXISTS",
	"ALTER DATABASE nornic SET LIMIT max_nodes = 1000000",
	"CREATE COMPOSITE DATABASE auditcomposite ALIAS seed FOR DATABASE nornic",
	"CREATE COMPOSITE DATABASE auditcomposite IF NOT EXISTS",
	"DROP COMPOSITE DATABASE auditcomposite",
	"CREATE DECAY PROFILE audit_decay OPTIONS {halfLifeSeconds: 3600, function: 'none', scope: 'NODE', scoreFrom: 'CREATED'}",
	"DROP DECAY PROFILE audit_decay",
	"DROP DECAY PROFILE audit_decay",
	"CREATE PROMOTION PROFILE audit_boost OPTIONS { multiplier: 1.5 }",
	"DROP PROMOTION PROFILE audit_boost",
	"SHOW USERS",
	"CREATE USER audited IF NOT EXISTS SET PASSWORD 'audited-password-1' CHANGE NOT REQUIRED",
	"CREATE USER audited IF NOT EXISTS SET PASSWORD 'audited-password-1' CHANGE NOT REQUIRED",
	"ALTER USER audited IF EXISTS SET STATUS SUSPENDED",
	"CREATE ROLE auditor IF NOT EXISTS",
	"CREATE ROLE auditor IF NOT EXISTS",
	"GRANT ROLE auditor TO audited",
	"GRANT TRAVERSE ON GRAPH nornic NODES AuditCase TO auditor",
	"GRANT EXECUTE PROCEDURE db.labels ON DBMS TO auditor",
	"REVOKE ROLE auditor FROM audited",
	"CREATE ROLE auditor2",
	"RENAME ROLE auditor2 TO auditor3",
	"DROP ROLE auditor3",
	"DENY READ {secret} ON GRAPH nornic NODES AuditCase TO auditor",
	"CREATE AUTH RULE audited_rule SET CONDITION true",
	"DROP AUTH RULE audited_rule",
	"DROP ROLE auditor IF EXISTS",
	"DROP USER audited IF EXISTS",
	"DROP USER audited IF EXISTS",
	"TERMINATE TRANSACTIONS 'neo4j-transaction-1'",

	"MATCH (n) WHERE n:AuditCase OR n:AuditBatch DETACH DELETE n",
}

// NothingToDo has pairs of statements: the second one finds that there is nothing
// to do and succeeds. A statement alone finds it at once. Every kind of command
// that can be a no-op is here, with IF EXISTS, IF NOT EXISTS or without either.
// An ALTER that sets what is set already is one if it writes no time of its own.
var NothingToDo = [][]string{
	{"DROP DECAY PROFILE IF EXISTS noop"},
	{"DROP PROMOTION PROFILE IF EXISTS noop"},
	{"DROP PROMOTION POLICY IF EXISTS noop"},
	{"CREATE DECAY PROFILE noop_decay OPTIONS {halfLifeSeconds: 3600, function: 'none', scope: 'NODE', scoreFrom: 'CREATED'}",
		"ALTER DECAY PROFILE noop_decay SET OPTIONS {halfLifeSeconds: 3600}"},
	{"CREATE DECAY PROFILE noop_binding FOR (n:NoOpFact) APPLY { DECAY PROFILE 'noop_decay' }",
		"ALTER DECAY PROFILE noop_binding FOR (n:NoOpFact) APPLY { DECAY PROFILE 'noop_decay' }"},
	{"CREATE PROMOTION PROFILE noop_boost OPTIONS { multiplier: 1.5 }",
		"ALTER PROMOTION PROFILE noop_boost SET OPTIONS { multiplier: 1.5 }"},
	{"CREATE PROMOTION POLICY noop_policy FOR (n:NoOpFact) APPLY { ON ACCESS { SET n.accessCount = n.accessCount + 1 } }",
		"CREATE PROMOTION POLICY noop_policy IF NOT EXISTS FOR (n:NoOpFact) APPLY { ON ACCESS { SET n.accessCount = n.accessCount + 1 } }"},
	{"ALTER PROMOTION POLICY noop_policy ENABLE", "ALTER PROMOTION POLICY noop_policy ENABLE"},
	{"ALTER PROMOTION POLICY noop_policy FOR (n:NoOpFact) APPLY { ON ACCESS { SET n.accessCount = n.accessCount + 2 } }",
		"ALTER PROMOTION POLICY noop_policy FOR (n:NoOpFact) APPLY { ON ACCESS { SET n.accessCount = n.accessCount + 2 } }"},

	{"DROP INDEX noop IF EXISTS"},
	{"DROP CONSTRAINT noop IF EXISTS"},
	{"CREATE INDEX noop_range IF NOT EXISTS FOR (n:NoOp) ON (n.a)", "CREATE INDEX noop_range IF NOT EXISTS FOR (n:NoOp) ON (n.a)"},
	{"CREATE TEXT INDEX noop_text IF NOT EXISTS FOR (n:NoOp) ON (n.b)", "CREATE TEXT INDEX noop_text IF NOT EXISTS FOR (n:NoOp) ON (n.b)"},
	{"CREATE POINT INDEX noop_point IF NOT EXISTS FOR (n:NoOp) ON (n.c)", "CREATE POINT INDEX noop_point IF NOT EXISTS FOR (n:NoOp) ON (n.c)"},
	{"CREATE LOOKUP INDEX noop_lookup IF NOT EXISTS FOR (n) ON EACH labels(n)", "CREATE LOOKUP INDEX noop_lookup IF NOT EXISTS FOR (n) ON EACH labels(n)"},
	{"CREATE FULLTEXT INDEX noop_words IF NOT EXISTS FOR (n:NoOp) ON EACH [n.d]", "CREATE FULLTEXT INDEX noop_words IF NOT EXISTS FOR (n:NoOp) ON EACH [n.d]"},
	{"CREATE VECTOR INDEX noop_vector IF NOT EXISTS FOR (n:NoOp) ON (n.e) OPTIONS {indexConfig: {`vector.dimensions`: 3}}",
		"CREATE VECTOR INDEX noop_vector IF NOT EXISTS FOR (n:NoOp) ON (n.e) OPTIONS {indexConfig: {`vector.dimensions`: 3}}"},
	{"CREATE INDEX noop_relation IF NOT EXISTS FOR ()-[r:NOOP]-() ON (r.a)", "CREATE INDEX noop_relation IF NOT EXISTS FOR ()-[r:NOOP]-() ON (r.a)"},
	{"CREATE CONSTRAINT noop_unique IF NOT EXISTS FOR (n:NoOp) REQUIRE n.f IS UNIQUE", "CREATE CONSTRAINT noop_unique IF NOT EXISTS FOR (n:NoOp) REQUIRE n.f IS UNIQUE"},
	{"CREATE CONSTRAINT noop_key IF NOT EXISTS FOR (n:NoOp) REQUIRE (n.g, n.h) IS NODE KEY", "CREATE CONSTRAINT noop_key IF NOT EXISTS FOR (n:NoOp) REQUIRE (n.g, n.h) IS NODE KEY"},
	{"CREATE CONSTRAINT noop_exists IF NOT EXISTS FOR (n:NoOp) REQUIRE n.i IS NOT NULL", "CREATE CONSTRAINT noop_exists IF NOT EXISTS FOR (n:NoOp) REQUIRE n.i IS NOT NULL"},
	{"CREATE CONSTRAINT noop_type IF NOT EXISTS FOR (n:NoOp) REQUIRE n.j IS :: STRING", "CREATE CONSTRAINT noop_type IF NOT EXISTS FOR (n:NoOp) REQUIRE n.j IS :: STRING"},

	{"DROP DATABASE noop IF EXISTS"},
	{"DROP COMPOSITE DATABASE noop IF EXISTS"},
	{"DROP ALIAS noop IF EXISTS FOR DATABASE"},
	{"ALTER DATABASE noop IF EXISTS SET OPTION txLogEnrichment 'FULL'"},
	{"CREATE DATABASE noopbase IF NOT EXISTS", "CREATE DATABASE noopbase IF NOT EXISTS"},
	{"CREATE ALIAS noopalias IF NOT EXISTS FOR DATABASE noopbase", "CREATE ALIAS noopalias IF NOT EXISTS FOR DATABASE noopbase"},
	{"CREATE COMPOSITE DATABASE noopcomposite IF NOT EXISTS", "CREATE COMPOSITE DATABASE noopcomposite IF NOT EXISTS"},

	{"DROP USER noop IF EXISTS"},
	{"ALTER USER noop IF EXISTS SET STATUS ACTIVE"},
	{"RENAME USER noop IF EXISTS TO noop2"},
	{"DROP ROLE noop IF EXISTS"},
	{"RENAME ROLE noop IF EXISTS TO noop2"},
	{"DROP AUTH RULE noop IF EXISTS"},
	{"CREATE USER noopuser IF NOT EXISTS SET PASSWORD 'noop-password-1' CHANGE NOT REQUIRED", "CREATE USER noopuser IF NOT EXISTS SET PASSWORD 'noop-password-1' CHANGE NOT REQUIRED"},
	{"CREATE ROLE nooprole IF NOT EXISTS", "CREATE ROLE nooprole IF NOT EXISTS"},
	{"CREATE ROLE noopcopy IF NOT EXISTS AS COPY OF nooprole", "CREATE ROLE noopcopy IF NOT EXISTS AS COPY OF nooprole"},
	{"CREATE AUTH RULE nooprule IF NOT EXISTS SET CONDITION true", "CREATE AUTH RULE nooprule IF NOT EXISTS SET CONDITION true"},
	{"GRANT ROLE nooprole TO noopuser", "GRANT ROLE nooprole TO noopuser"},
	{"REVOKE ROLE nooprole FROM noopuser", "REVOKE ROLE nooprole FROM noopuser"},
	{"GRANT TRAVERSE ON GRAPH nornic NODES NoOp TO nooprole", "GRANT TRAVERSE ON GRAPH nornic NODES NoOp TO nooprole"},
	{"DENY READ {secret} ON GRAPH nornic NODES NoOp TO nooprole", "DENY READ {secret} ON GRAPH nornic NODES NoOp TO nooprole"},
	{"REVOKE GRANT TRAVERSE ON GRAPH nornic NODES NoOp FROM nooprole", "REVOKE GRANT TRAVERSE ON GRAPH nornic NODES NoOp FROM nooprole"},
	{"GRANT EXECUTE PROCEDURE db.labels ON DBMS TO nooprole", "GRANT EXECUTE PROCEDURE db.labels ON DBMS TO nooprole"},
	{"REVOKE EXECUTE PROCEDURE db.labels ON DBMS FROM nooprole", "REVOKE EXECUTE PROCEDURE db.labels ON DBMS FROM nooprole"},
	{"TERMINATE TRANSACTIONS 'neo4j-transaction-1'"},
	{"CALL apoc.embedding.pause()", "CALL apoc.embedding.pause()"},
	{"CALL apoc.embedding.resume()", "CALL apoc.embedding.resume()"},
	{"MATCH (n:NoOpNever) DETACH DELETE n"},
	{"CREATE (:NoOpNode {id: 1})", "MERGE (:NoOpNode {id: 1})"},
}

func init() {
	for _, statements := range NothingToDo {
		Statements = append(Statements, statements...)
	}
}

// RegisterProcedures registers the procedures auditcases.* that Statements call,
// as a plugin or a Go program does. What they declare is not what they do.
// ownContext returns a context that has nothing to do with the statement, for a
// handler that uses one of its own; for example t.Context.
func RegisterProcedures(ownContext func() context.Context) error {
	write := func(own bool, fail error) cypher.ProcedureHandler {
		return func(ctx context.Context, exec *cypher.StorageExecutor, _ string, _ []interface{}) (*cypher.ExecuteResult, error) {
			if own {
				ctx = ownContext()
			}
			result, err := exec.Execute(ctx, "CREATE (:AuditRegistered) RETURN 1 AS n", nil)
			if err == nil {
				err = fail
			}
			return result, err
		}
	}
	// Without the counters of what it ran.
	ownResult := func(handler cypher.ProcedureHandler) cypher.ProcedureHandler {
		return func(ctx context.Context, exec *cypher.StorageExecutor, text string, args []interface{}) (*cypher.ExecuteResult, error) {
			if _, err := handler(ctx, exec, text, args); err != nil {
				return nil, err
			}
			return &cypher.ExecuteResult{Columns: []string{"n"}, Rows: [][]interface{}{{int64(1)}}}, nil
		}
	}
	for _, procedure := range []struct {
		name    string
		mode    cypher.ProcedureMode
		handler cypher.ProcedureHandler
	}{
		{"omitted", "", write(false, nil)},
		{"other", "OTHER", write(false, nil)},
		{"declaredRead", cypher.ProcedureModeRead, write(false, nil)},
		{"ownContext", cypher.ProcedureModeRead, ownResult(write(true, nil))},
		{"ownResult", cypher.ProcedureModeRead, ownResult(write(false, nil))},
		{"writesAndFails", cypher.ProcedureModeRead, write(false, fmt.Errorf("failed after its write"))},
		{"nothing", cypher.ProcedureModeWrite, func(context.Context, *cypher.StorageExecutor, string, []interface{}) (*cypher.ExecuteResult, error) {
			return &cypher.ExecuteResult{Columns: []string{"n"}, Rows: [][]interface{}{{int64(1)}}}, nil
		}},
	} {
		name := "auditcases." + procedure.name
		if err := cypher.RegisterUserProcedure(cypher.ProcedureSpec{Name: name, Mode: procedure.mode, Signature: name + "() :: (n :: INTEGER)"}, procedure.handler); err != nil {
			return err
		}
	}
	return nil
}

// Stored is what a store holds.
type Stored struct{ data, administration [sha256.Size]byte }

// Change says what kind of change led from s to later.
func (s Stored) Change(later Stored) audit.Change {
	switch {
	case s.administration != later.administration:
		return audit.AdministrationChange
	case s.data != later.data:
		return audit.DataChange
	}
	return audit.NoChange
}

// ReadStored reads all databases of engine. The system database (users, roles,
// rights and the catalog), stored procedures and policies are administration.
func ReadStored(ctx context.Context, engine storage.Engine) (Stored, error) {
	var data, administration []string
	nodes, err := engine.AllNodes(ctx)
	if err != nil {
		return Stored{}, err
	}
	for _, node := range nodes {
		line, err := valueconvert.PropertyJSON.Marshal([]any{node.ID, node.Labels, node.Properties})
		if err != nil {
			return Stored{}, err
		}
		if strings.HasPrefix(string(node.ID), "system:") || slices.Contains(node.Labels, "_ProcedureCatalog") {
			administration = append(administration, string(line))
		} else {
			data = append(data, string(line))
		}
	}
	edges, err := engine.AllEdges(ctx)
	if err != nil {
		return Stored{}, err
	}
	for _, edge := range edges {
		line, err := valueconvert.PropertyJSON.Marshal([]any{edge.ID, edge.Type, edge.StartNode, edge.EndNode, edge.Properties})
		if err != nil {
			return Stored{}, err
		}
		data = append(data, string(line))
	}
	schemas, policies, err := readSchemas(ctx, engine)
	if err != nil {
		return Stored{}, err
	}
	data, administration = append(data, schemas...), append(administration, policies...)
	sum := func(lines []string) [sha256.Size]byte {
		slices.Sort(lines)
		return sha256.Sum256([]byte(strings.Join(lines, "\n")))
	}
	return Stored{sum(data), sum(administration)}, nil
}

// readSchemas returns the schema and, apart from it, the policies of every
// database that has any.
func readSchemas(ctx context.Context, engine storage.Engine) (data, administration []string, err error) {
	for inner := engine; inner != nil; {
		if schemas, ok := inner.(interface {
			ListNamespaces() []string
			GetSchemaForNamespace(string) *storage.SchemaManager
		}); ok {
			for _, namespace := range schemas.ListNamespaces() {
				definition, err := schemas.GetSchemaForNamespace(namespace).ExportDefinition(ctx)
				if err != nil {
					return nil, nil, err
				}
				policies := &storage.SchemaDefinition{DecayProfileBundles: definition.DecayProfileBundles, DecayProfileBindings: definition.DecayProfileBindings,
					PromotionProfiles: definition.PromotionProfiles, PromotionPolicies: definition.PromotionPolicies}
				administered, err := storage.EncodeSchemaDefinition(policies)
				if err != nil {
					return nil, nil, err
				}
				schema := *definition
				schema.LabelTokens, schema.RelationshipTypeTokens = nil, nil
				schema.DecayProfileBundles, schema.DecayProfileBindings, schema.PromotionProfiles, schema.PromotionPolicies = nil, nil, nil, nil
				rest, err := storage.EncodeSchemaDefinition(&schema)
				if err != nil {
					return nil, nil, err
				}
				data = append(data, namespace+string(rest))
				if len(definition.DecayProfileBundles)+len(definition.DecayProfileBindings)+len(definition.PromotionProfiles)+len(definition.PromotionPolicies) > 0 {
					administration = append(administration, namespace+string(administered))
				}
			}
			break
		}
		wrapper, ok := inner.(storage.EngineUnwrapper)
		if !ok {
			return nil, nil, fmt.Errorf("%T has no schema", inner)
		}
		inner = wrapper.GetInnerEngine()
	}
	return data, administration, nil
}
