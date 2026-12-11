package pg

import (
	"context"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
)

// InsertNode maps kinds and inserts through the caller's decoded SQL execution.
// The caller establishes mutation admission, metadata boundaries and graph selection.
// This helper begins no SQL unit and never commits independently.
func InsertNode(ctx context.Context, graphID int32, mapper KindMapper, execute func(string, map[string]any) graph.Result, properties *graph.Properties, kinds ...graph.Kind) (*graph.Node, error) {
	if kindIDSlice, err := mapper.AssertKinds(ctx, kinds); err != nil {
		return nil, err
	} else if propertiesJSONB, err := pgsql.PropertiesToJSONB(properties); err != nil {
		return nil, err
	} else {
		var (
			node   graph.Node
			result = execute(createNodeStatement, map[string]any{
				"graph_id":   graphID,
				"kind_ids":   kindIDSlice,
				"properties": propertiesJSONB,
			})
		)

		if found, err := scanInsertResult(result, &node); !found || err != nil {
			return nil, err
		}

		return &node, nil
	}
}

// ApplyNodeUpdates dispatches pending kind/property changes through the supplied builder.
// The builder retains its original caller execution and current graph selection.
func ApplyNodeUpdates(nodes graph.NodeQuery, node *graph.Node) error {
	var (
		properties       = node.Properties
		updateStatements []graph.Criteria
	)

	if addedKinds := node.AddedKinds; len(addedKinds) > 0 {
		updateStatements = append(updateStatements, query.AddKinds(query.Node(), addedKinds))
	}

	if deletedKinds := node.DeletedKinds; len(deletedKinds) > 0 {
		updateStatements = append(updateStatements, query.DeleteKinds(query.Node(), deletedKinds))
	}

	if modifiedProperties := properties.ModifiedProperties(); len(modifiedProperties) > 0 {
		updateStatements = append(updateStatements, query.SetProperties(query.Node(), modifiedProperties))
	}

	if deletedProperties := properties.DeletedProperties(); len(deletedProperties) > 0 {
		updateStatements = append(updateStatements, query.DeleteProperties(query.Node(), deletedProperties...))
	}

	return nodes.Filter(query.Equals(query.NodeID(), node.ID)).Query(func(results graph.Result) error {
		// Query closes the mutation result after this delegate returns.
		return results.Error()
	}, updateStatements...)
}

// InsertRelationship maps the kind and inserts through caller-owned SQL execution.
// The caller owns mutation admission, metadata timing, graph selection and completion.
func InsertRelationship(ctx context.Context, graphID int32, mapper KindMapper, execute func(string, map[string]any) graph.Result, startNodeID, endNodeID graph.ID, kind graph.Kind, properties *graph.Properties) (*graph.Relationship, error) {
	if kindIDSlice, err := mapper.AssertKinds(ctx, graph.Kinds{kind}); err != nil {
		return nil, err
	} else if propertiesJSONB, err := pgsql.PropertiesToJSONB(properties); err != nil {
		return nil, err
	} else {
		var (
			edge   graph.Relationship
			result = execute(createEdgeStatement, map[string]any{
				"graph_id":   graphID,
				"start_id":   startNodeID,
				"end_id":     endNodeID,
				"kind_id":    kindIDSlice[0],
				"properties": propertiesJSONB,
			})
		)

		if found, err := scanInsertResult(result, &edge); !found || err != nil {
			return nil, err
		}

		return &edge, nil
	}
}

// scanInsertResult completes the stream before the caller returns its decoded entity.
func scanInsertResult(result graph.Result, target any) (_ bool, err error) {
	defer func() {
		result.Close()
		if err == nil {
			err = result.Error()
		}
	}()

	if !result.Next() {
		return false, nil
	}
	return true, result.Scan(target)
}

// UpdateRelationshipProperties applies pending property changes through supplied SQL.
// It preserves the native ID-addressed update: no graph lookup or metadata boundary
// is introduced. The caller must establish mutation admission before invoking it.
func UpdateRelationshipProperties(ctx context.Context, execute func(context.Context, string, ...any) (pgconn.CommandTag, error), relationship *graph.Relationship) error {
	var (
		modifiedProperties    = relationship.Properties.ModifiedProperties()
		deletedProperties     = relationship.Properties.DeletedProperties()
		numModifiedProperties = len(modifiedProperties)
		numDeletedProperties  = len(deletedProperties)

		statement string
		arguments []any
	)

	if numModifiedProperties > 0 {
		if jsonbArgument, err := pgsql.ValueToJSONB(modifiedProperties); err != nil {
			return err
		} else {
			arguments = append(arguments, jsonbArgument)
		}

		if numDeletedProperties > 0 {
			if textArrayArgument, err := pgsql.StringSliceToTextArray(deletedProperties); err != nil {
				return err
			} else {
				arguments = append(arguments, textArrayArgument)
			}

			statement = edgePropertySetAndDeleteStatement
		} else {
			statement = edgePropertySetOnlyStatement
		}
	} else if numDeletedProperties > 0 {
		if textArrayArgument, err := pgsql.StringSliceToTextArray(deletedProperties); err != nil {
			return err
		} else {
			arguments = append(arguments, textArrayArgument)
		}

		statement = edgePropertyDeleteOnlyStatement
	}

	_, err := execute(ctx, statement, append(arguments, relationship.ID)...)
	return err
}
