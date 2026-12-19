package cypher

// Author: declared-list-owners lane (Claude), 2026-10-30: procedure headers are read from their registration.

import (
	"context"
	"fmt"
	"strings"
)

// =============================================================================
// APOC Periodic/Batch Operations
// =============================================================================

// callApocPeriodicIterate performs batch processing with periodic commits.
// CALL apoc.periodic.iterate(cypherIterate, cypherAction, {batchSize:1000, parallel:false})
// This is used for large-scale data processing to avoid memory issues.
func (e *StorageExecutor) callApocPeriodicIterate(ctx context.Context, procedure string, args []interface{}) (*ExecuteResult, error) {
	iterateQuery, err := requiredProcedureString(procedure, args, 0, "iterate")
	if err != nil {
		return nil, err
	}
	actionQuery, err := requiredProcedureString(procedure, args, 1, "action")
	if err != nil {
		return nil, err
	}
	config, err := optionalProcedureMap(procedure, args, 2, "config")
	if err != nil {
		return nil, err
	}

	// Extract config options
	batchSize := 1000
	if bs, ok := toInt(config["batchSize"]); ok && bs > 0 {
		batchSize = bs
	}

	// The config's params entry is the parameter source of both inner
	// statements (APOC's contract for apoc.periodic.iterate). Its values were
	// evaluated with the call's own parameters, so an entry may be an
	// expression over them; the entry itself, not the outer statement's
	// parameter map, is what the action and iterate statements receive.
	configParams, err := optionalProcedureMap(procedure, []interface{}{config["params"]}, 0, "params")
	if err != nil {
		return nil, err
	}

	// An action that calls an internal function is the call's error
	// (#1105), not a failure per row.
	if err := e.admitUserCalls(ctx, actionQuery); err != nil {
		return nil, err
	}

	// Execute the iterate query to get data to process
	iterateResult, err := e.executePeriodicBatch(ctx, procedure, func(batchCtx context.Context, batch *StorageExecutor) (*ExecuteResult, error) {
		return batch.executeUserStatement(batchCtx, iterateQuery, configParams)
	})
	if err != nil {
		return nil, fmt.Errorf("iterate query failed: %w", err)
	}

	// Process in batches
	totalRows := len(iterateResult.Rows)
	batches := (totalRows + batchSize - 1) / batchSize

	stats := &QueryStats{}
	errorCount := int64(0)
	successCount := int64(0)
	failedBatches := int64(0)
	// errorMessages counts failed executions, not the rows in their batches;
	// batchErrors counts the batches it failed. Both are owned here, the one
	// place that runs the batches and sees their errors.
	errorMessages := make(map[string]interface{})
	batchErrors := make(map[string]interface{})

	for batchNum := 0; batchNum < batches; batchNum++ {
		startIdx := batchNum * batchSize
		endIdx := startIdx + batchSize
		if endIdx > totalRows {
			endIdx = totalRows
		}

		batchStats := &QueryStats{}
		_, batchErr := e.executePeriodicBatch(ctx, procedure, func(batchCtx context.Context, batch *StorageExecutor) (*ExecuteResult, error) {
			for i := startIdx; i < endIdx; i++ {
				row := iterateResult.Rows[i]
				// An iterate row's columns are the action's parameters; a
				// column of the same name as a configured parameter is that
				// row's value.
				params := make(map[string]interface{}, len(configParams)+len(iterateResult.Columns))
				for name, value := range configParams {
					params[name] = value
				}
				for j, col := range iterateResult.Columns {
					if j < len(row) {
						params[col] = row[j]
					}
				}
				actionResult, err := batch.executeUserStatement(withValueBindings(batchCtx, params), actionQuery, params)
				if err != nil {
					return nil, err
				}
				if actionResult.Stats != nil {
					addQueryStats(batchStats, actionResult.Stats)
				}
			}
			return &ExecuteResult{Stats: batchStats}, nil
		})
		if batchErr != nil {
			// Cancellation remains the call's error instead of being counted as a
			// failed batch. Other batch failures, including arithmetic/type
			// expression failures, are reported in the APOC summary below.
			if ctx.Err() != nil {
				return nil, batchErr
			}
			failedOperations := int64(endIdx - startIdx)
			errorCount += failedOperations
			failedBatches++
			message := batchErr.Error()
			operations, _ := errorMessages[message].(int64)
			errorMessages[message] = operations + 1
			batchCount, _ := batchErrors[message].(int64)
			batchErrors[message] = batchCount + 1
			continue
		}
		successCount += int64(endIdx - startIdx)
		addQueryStats(stats, batchStats)
	}

	return &ExecuteResult{
		Columns: columnNames(periodicIterateColumns),
		Rows: [][]interface{}{
			{
				int64(batches),   // batches
				int64(totalRows), // total
				int64(0),         // timeTaken (ms) - not measured
				successCount,     // committedOperations
				errorCount,       // failedOperations
				failedBatches,    // failedBatches
				int64(0),         // retries
				errorMessages,    // errorMessages
				map[string]interface{}{ // batch
					"total":     int64(batches),
					"committed": int64(batches) - failedBatches,
					"failed":    failedBatches,
					"errors":    batchErrors,
				},
				map[string]interface{}{ // operations
					"total":     int64(totalRows),
					"committed": successCount,
					"failed":    errorCount,
					"errors":    errorMessages,
				},
				false,                    // wasTerminated
				map[string]interface{}{}, // failedParams
				map[string]interface{}{ // updateStatistics
					"nodesCreated":         stats.NodesCreated,
					"nodesDeleted":         stats.NodesDeleted,
					"relationshipsCreated": stats.RelationshipsCreated,
					"relationshipsDeleted": stats.RelationshipsDeleted,
					"propertiesSet":        stats.PropertiesSet,
				},
			},
		},
		Stats: stats,
	}, nil
}

// callApocPeriodicCommit performs a query with periodic commits.
// CALL apoc.periodic.commit(statement, params) YIELD updates, executions, runtime, batches, failedBatches, batchErrors, failedCommits, commitErrors, wasTerminated
// This commits every N operations to avoid large transactions.
func (e *StorageExecutor) callApocPeriodicCommit(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	const procedure = "apoc.periodic.commit"
	statement, err := requiredProcedureString(procedure, args, 0, "statement")
	if err != nil {
		return nil, err
	}
	params, err := optionalProcedureMap(procedure, args, 1, "params")
	if err != nil {
		return nil, err
	}

	// Extract limit from params if present
	limit := 10000
	if l, ok := toInt(params["limit"]); ok && l > 0 {
		limit = l
	}

	// A statement that calls an internal function is the call's error
	// (#1105), not a run that stops at its first failure.
	if err := e.admitUserCalls(ctx, statement); err != nil {
		return nil, err
	}
	if err := e.checkPeriodicTransactionScope(ctx, procedure); err != nil {
		return nil, err
	}

	// Execute the statement repeatedly until it affects 0 rows
	totalUpdates := int64(0)
	executions := int64(0)
	batches := int64(0)
	failedBatches := int64(0)
	batchErrors := make(map[string]interface{})
	failedCommits := int64(0)
	commitErrors := make(map[string]interface{})
	stats := &QueryStats{}

	for {
		// Add LIMIT to statement if not present
		stmtUpper := upperASCII(statement)
		if !strings.Contains(stmtUpper, "LIMIT") {
			statement = statement + fmt.Sprintf(" LIMIT %d", limit)
		}

		statementSucceeded := false
		result, err := e.executePeriodicBatch(ctx, procedure, func(batchCtx context.Context, batch *StorageExecutor) (*ExecuteResult, error) {
			result, err := batch.executeUserStatement(batchCtx, statement, params)
			statementSucceeded = err == nil
			return result, err
		})
		batches++
		if err != nil {
			// A failed statement is an attempted batch. Expose its error in
			// the APOC result instead of returning a zero-work success.
			// Cancellation and fatal expression failures remain call errors.
			if ctx.Err() != nil || getExpressionFailure(ctx) != nil {
				return nil, err
			}
			message := err.Error()
			if statementSucceeded {
				failedCommits++
				count, _ := commitErrors[message].(int64)
				commitErrors[message] = count + 1
			} else {
				failedBatches++
				count, _ := batchErrors[message].(int64)
				batchErrors[message] = count + 1
			}
			break
		}

		// Check if any updates were made
		updates := int64(0)
		if result.Stats != nil {
			updates = int64(result.Stats.NodesCreated + result.Stats.NodesDeleted +
				result.Stats.RelationshipsCreated + result.Stats.RelationshipsDeleted +
				result.Stats.PropertiesSet)

			addQueryStats(stats, result.Stats)
		}

		if updates == 0 {
			break
		}
		executions++
		totalUpdates += updates

		// Safety limit
		if executions > 1000 {
			break
		}
	}

	return &ExecuteResult{
		Columns: columnNames(apocPeriodicCommitColumns),
		Rows: [][]interface{}{
			{totalUpdates, executions, int64(0), batches, failedBatches, batchErrors, failedCommits, commitErrors, false},
		},
		Stats: stats,
	}, nil
}
