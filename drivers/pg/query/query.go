package query

import (
	_ "embed"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/graph"
)

// Executor supplies the only transaction operation required by metadata queries.
// The caller retains SQL, guard, result, and commit ownership.
type Executor interface {
	// Raw executes trusted internal SQL in the caller's current session.
	Raw(string, map[string]any) graph.Result
}

// Query builds PostgreSQL metadata operations over caller-supplied execution.
type Query struct {
	// tx retains the supplied executor without constructing a graph transaction.
	tx Executor
}

// On binds metadata operations to a graph transaction without acquiring resources.
func On(tx graph.Transaction) Query {
	return OnExecutor(tx)
}

// OnExecutor binds metadata operations to independent execution without a graph transaction.
func OnExecutor(tx Executor) Query {
	return Query{
		tx: tx,
	}
}

// exec drains trusted metadata commands before reporting their terminal SQL error.
func (s Query) exec(statement string, args map[string]any) (commandErr error) {
	result := s.tx.Raw(statement, args)
	defer func() {
		result.Close()
		commandErr = result.Error()
	}()

	return nil
}

func (s Query) describeGraphPartition(name string) (model.GraphPartition, error) {
	graphPartition := model.NewGraphPartition(name)

	if tableIndexDefinitions, err := s.SelectTableIndexDefinitions(name); err != nil {
		return graphPartition, err
	} else {
		for _, tableIndexDefinition := range tableIndexDefinitions {
			if captureGroups := pgPropertyIndexRegex.FindStringSubmatch(tableIndexDefinition); captureGroups == nil {
				// If this index does not match our expected column index format then report it as a potential error
				if !pgColumnIndexRegex.MatchString(tableIndexDefinition) {
					return graphPartition, fmt.Errorf("regex mis-match on schema definition: %s", tableIndexDefinition)
				}
			} else {
				indexName := captureGroups[pgIndexRegexGroupName]

				if captureGroups[pgIndexRegexGroupUnique] == pgIndexUniqueStr {
					graphPartition.Constraints[indexName] = graph.Constraint{
						Name:  indexName,
						Field: captureGroups[pgIndexRegexGroupUsingFields],
						Type:  parsePostgresIndexType(captureGroups[pgIndexRegexGroupIndexType]),
					}
				} else {
					graphPartition.Indexes[indexName] = graph.Index{
						Name:  indexName,
						Field: captureGroups[pgIndexRegexGroupUsingFields],
						Type:  parsePostgresIndexType(captureGroups[pgIndexRegexGroupIndexType]),
					}
				}
			}
		}
	}

	return graphPartition, nil
}

func (s Query) SelectKinds() (map[graph.Kind]int16, error) {
	return s.selectKinds(sqlSelectKinds, nil)
}

// SelectKindsByNames resolves only requested names and never registers them.
func (s Query) SelectKindsByNames(names []string) (map[graph.Kind]int16, error) {
	return s.selectKinds(selectKindsByNamesQuery, map[string]any{"names": names})
}

func (s Query) selectKinds(statement string, parameters map[string]any) (map[graph.Kind]int16, error) {
	var (
		kindID   int16
		kindName string

		kinds  = map[graph.Kind]int16{}
		result = s.tx.Raw(statement, parameters)
	)

	defer result.Close()

	for result.Next() {
		if err := result.Scan(&kindID, &kindName); err != nil {
			return nil, err
		}

		kinds[graph.StringKind(kindName)] = kindID
	}

	return kinds, result.Error()
}

func (s Query) selectGraphPartitions(graphID int32) (model.GraphPartitions, error) {
	var (
		nodePartitionName = model.NodePartitionTableName(graphID)
		edgePartitionName = model.EdgePartitionTableName(graphID)
	)

	if nodePartition, err := s.describeGraphPartition(nodePartitionName); err != nil {
		return model.GraphPartitions{}, err
	} else if edgePartition, err := s.describeGraphPartition(edgePartitionName); err != nil {
		return model.GraphPartitions{}, err
	} else {
		return model.GraphPartitions{
			Node: nodePartition,
			Edge: edgePartition,
		}, nil
	}
}

func (s Query) selectGraphPartialByName(name string) (model.Graph, error) {
	var (
		graphID int32
		result  = s.tx.Raw(sqlSelectGraphByName, map[string]any{
			"name": name,
		})
	)

	defer result.Close()

	if !result.Next() {
		return model.Graph{}, pgx.ErrNoRows
	}

	if err := result.Scan(&graphID); err != nil {
		return model.Graph{}, err
	}

	return model.Graph{
		ID:   graphID,
		Name: name,
	}, result.Error()
}

func (s Query) SelectGraphByName(name string) (model.Graph, error) {
	if definition, err := s.selectGraphPartialByName(name); err != nil {
		return model.Graph{}, err
	} else if graphPartitions, err := s.selectGraphPartitions(definition.ID); err != nil {
		return model.Graph{}, err
	} else {
		definition.Partitions = graphPartitions
		return definition, nil
	}
}

func (s Query) selectGraphPartials() ([]model.Graph, error) {
	var (
		graphID   int32
		graphName string
		graphs    []model.Graph

		result = s.tx.Raw(sqlSelectGraphs, nil)
	)

	defer result.Close()

	for result.Next() {
		if err := result.Scan(&graphID, &graphName); err != nil {
			return nil, err
		} else {
			graphs = append(graphs, model.Graph{
				ID:   graphID,
				Name: graphName,
			})
		}
	}

	return graphs, result.Error()
}

func (s Query) SelectGraphs() (map[string]model.Graph, error) {
	if definitions, err := s.selectGraphPartials(); err != nil {
		return nil, err
	} else {
		indexed := map[string]model.Graph{}

		for _, definition := range definitions {
			if graphPartitions, err := s.selectGraphPartitions(definition.ID); err != nil {
				return nil, err
			} else {
				definition.Partitions = graphPartitions
				indexed[definition.Name] = definition
			}
		}

		return indexed, nil
	}
}

func (s Query) CreatePropertyIndex(indexName, tableName, fieldName string, indexType graph.IndexType) error {
	return s.exec(formatCreatePropertyIndex(indexName, tableName, fieldName, indexType), nil)
}

func (s Query) CreatePropertyConstraint(indexName, tableName, fieldName string, indexType graph.IndexType) error {
	if indexType != graph.BTreeIndex {
		return fmt.Errorf("only b-tree indexing is supported for property constraints")
	}

	return s.exec(formatCreatePropertyConstraint(indexName, tableName, fieldName, indexType), nil)
}

func (s Query) DropIndex(indexName string) error {
	return s.exec(formatDropPropertyIndex(indexName), nil)
}

func (s Query) DropConstraint(constraintName string) error {
	return s.exec(formatDropPropertyConstraint(constraintName), nil)
}

func (s Query) CreateSchema() error {
	if err := s.exec(sqlSchemaUp, nil); err != nil {
		return err
	}

	return nil
}

func (s Query) DropSchema() error {
	if err := s.exec(sqlSchemaDown, nil); err != nil {
		return err
	}

	return nil
}

// InstallP5AdjacencyShadow installs the opt-in P5 adjacency materialization
// used only by the feasibility study. Normal schema creation never calls it.
func (s Query) InstallP5AdjacencyShadow() error {
	return s.exec(sqlP5AdjacencyShadowUp, nil)
}

// DropP5AdjacencyShadow removes the opt-in P5 feasibility schema without
// changing the core graph schema.
func (s Query) DropP5AdjacencyShadow() error {
	return s.exec(sqlP5AdjacencyShadowDown, nil)
}

func (s Query) insertGraph(name string) (model.Graph, error) {
	var (
		graphID int32
		result  = s.tx.Raw(sqlInsertGraph, map[string]any{
			"name": name,
		})
	)

	defer result.Close()

	if !result.Next() {
		return model.Graph{}, result.Error()
	}

	if err := result.Scan(&graphID); err != nil {
		return model.Graph{}, fmt.Errorf("failed mapping ID from graph entry creation: %w", err)
	}

	return model.Graph{
		ID:   graphID,
		Name: name,
	}, nil
}

func (s Query) CreatePartitionTable(name, parent string, graphID int32) (model.GraphPartition, error) {
	if err := s.exec(formatCreatePartitionTable(name, parent, graphID), nil); err != nil {
		return model.GraphPartition{}, err
	}
	// Keep each command separate for pgx connections using prepared statements.
	if parent == model.NodeTable {
		if err := s.exec(formatCreateNodeDeleteTrigger(name), nil); err != nil {
			return model.GraphPartition{}, err
		}
	}

	return model.GraphPartition{
		Name: name,
	}, nil
}

func (s Query) SelectTableIndexDefinitions(tableName string) ([]string, error) {
	var (
		definition  string
		definitions []string

		result = s.tx.Raw(sqlSelectTableIndexes, map[string]any{
			"tablename": tableName,
		})
	)

	defer result.Close()

	for result.Next() {
		if err := result.Scan(&definition); err != nil {
			return nil, err
		}

		definitions = append(definitions, strings.ToLower(definition))
	}

	return definitions, result.Error()
}

func (s Query) SelectKindID(kind graph.Kind) (int16, error) {
	var (
		kindID int16
		result = s.tx.Raw(sqlSelectKindID, map[string]any{
			"name": kind.String(),
		})
	)

	defer result.Close()

	if !result.Next() {
		return -1, pgx.ErrNoRows
	}

	if err := result.Scan(&kindID); err != nil {
		return -1, err
	}

	return kindID, result.Error()
}

func (s Query) assertGraphPartitionIndexes(partitions model.GraphPartitions, indexChanges model.IndexChangeSet) error {
	for _, indexToRemove := range append(indexChanges.NodeIndexesToRemove, indexChanges.EdgeIndexesToRemove...) {
		if err := s.DropIndex(indexToRemove); err != nil {
			return err
		}
	}

	for _, constraintToRemove := range append(indexChanges.NodeConstraintsToRemove, indexChanges.EdgeConstraintsToRemove...) {
		if err := s.DropConstraint(constraintToRemove); err != nil {
			return err
		}
	}

	for indexName, index := range indexChanges.NodeIndexesToAdd {
		if err := s.CreatePropertyIndex(indexName, partitions.Node.Name, index.Field, index.Type); err != nil {
			return err
		}
	}

	for constraintName, constraint := range indexChanges.NodeConstraintsToAdd {
		if err := s.CreatePropertyConstraint(constraintName, partitions.Node.Name, constraint.Field, constraint.Type); err != nil {
			return err
		}
	}

	for indexName, index := range indexChanges.EdgeIndexesToAdd {
		if err := s.CreatePropertyIndex(indexName, partitions.Edge.Name, index.Field, index.Type); err != nil {
			return err
		}
	}

	for constraintName, constraint := range indexChanges.EdgeConstraintsToAdd {
		if err := s.CreatePropertyConstraint(constraintName, partitions.Edge.Name, constraint.Field, constraint.Type); err != nil {
			return err
		}
	}

	return nil
}

func (s Query) AssertGraph(schema graph.Graph, definition model.Graph) (model.Graph, error) {
	var (
		requiredNodePartition = model.NewGraphPartitionFromSchema(definition.Partitions.Node.Name, schema.NodeIndexes, schema.NodeConstraints)
		requiredEdgePartition = model.NewGraphPartitionFromSchema(definition.Partitions.Edge.Name, schema.EdgeIndexes, schema.EdgeConstraints)
		indexChangeSet        = model.NewIndexChangeSet()
	)

	if presentNodePartition, err := s.describeGraphPartition(definition.Partitions.Node.Name); err != nil {
		return model.Graph{}, err
	} else {
		for presentNodeIndexName := range presentNodePartition.Indexes {
			if _, hasMatchingDefinition := requiredNodePartition.Indexes[presentNodeIndexName]; !hasMatchingDefinition {
				indexChangeSet.NodeIndexesToRemove = append(indexChangeSet.NodeIndexesToRemove, presentNodeIndexName)
			}
		}

		for presentNodeConstraintName := range presentNodePartition.Constraints {
			if _, hasMatchingDefinition := requiredNodePartition.Constraints[presentNodeConstraintName]; !hasMatchingDefinition {
				indexChangeSet.NodeConstraintsToRemove = append(indexChangeSet.NodeConstraintsToRemove, presentNodeConstraintName)
			}
		}

		for requiredNodeIndexName, requiredNodeIndex := range requiredNodePartition.Indexes {
			if presentNodeIndex, hasMatchingDefinition := presentNodePartition.Indexes[requiredNodeIndexName]; !hasMatchingDefinition {
				indexChangeSet.NodeIndexesToAdd[requiredNodeIndexName] = requiredNodeIndex
			} else if requiredNodeIndex.Type != presentNodeIndex.Type {
				indexChangeSet.NodeIndexesToRemove = append(indexChangeSet.NodeIndexesToRemove, requiredNodeIndexName)
				indexChangeSet.NodeIndexesToAdd[requiredNodeIndexName] = requiredNodeIndex
			}
		}

		for requiredNodeConstraintName, requiredNodeConstraint := range requiredNodePartition.Constraints {
			if presentNodeConstraint, hasMatchingDefinition := presentNodePartition.Constraints[requiredNodeConstraintName]; !hasMatchingDefinition {
				indexChangeSet.NodeConstraintsToAdd[requiredNodeConstraintName] = requiredNodeConstraint
			} else if requiredNodeConstraint.Type != presentNodeConstraint.Type {
				indexChangeSet.NodeConstraintsToRemove = append(indexChangeSet.NodeConstraintsToRemove, requiredNodeConstraintName)
				indexChangeSet.NodeConstraintsToAdd[requiredNodeConstraintName] = requiredNodeConstraint
			}
		}
	}

	if presentEdgePartition, err := s.describeGraphPartition(definition.Partitions.Edge.Name); err != nil {
		return model.Graph{}, err
	} else {
		for presentEdgeIndexName := range presentEdgePartition.Indexes {
			if _, hasMatchingDefinition := requiredEdgePartition.Indexes[presentEdgeIndexName]; !hasMatchingDefinition {
				indexChangeSet.EdgeIndexesToRemove = append(indexChangeSet.EdgeIndexesToRemove, presentEdgeIndexName)
			}
		}

		for presentEdgeConstraintName := range presentEdgePartition.Constraints {
			if _, hasMatchingDefinition := requiredEdgePartition.Constraints[presentEdgeConstraintName]; !hasMatchingDefinition {
				indexChangeSet.EdgeConstraintsToRemove = append(indexChangeSet.EdgeConstraintsToRemove, presentEdgeConstraintName)
			}
		}

		for requiredEdgeIndexName, requiredEdgeIndex := range requiredEdgePartition.Indexes {
			if presentEdgeIndex, hasMatchingDefinition := presentEdgePartition.Indexes[requiredEdgeIndexName]; !hasMatchingDefinition {
				indexChangeSet.EdgeIndexesToAdd[requiredEdgeIndexName] = requiredEdgeIndex
			} else if requiredEdgeIndex.Type != presentEdgeIndex.Type {
				indexChangeSet.EdgeIndexesToRemove = append(indexChangeSet.EdgeIndexesToRemove, requiredEdgeIndexName)
				indexChangeSet.EdgeIndexesToAdd[requiredEdgeIndexName] = requiredEdgeIndex
			}
		}

		for requiredEdgeConstraintName, requiredEdgeConstraint := range requiredEdgePartition.Constraints {
			if presentEdgeConstraint, hasMatchingDefinition := presentEdgePartition.Constraints[requiredEdgeConstraintName]; !hasMatchingDefinition {
				indexChangeSet.EdgeConstraintsToAdd[requiredEdgeConstraintName] = requiredEdgeConstraint
			} else if requiredEdgeConstraint.Type != presentEdgeConstraint.Type {
				indexChangeSet.EdgeConstraintsToRemove = append(indexChangeSet.EdgeConstraintsToRemove, requiredEdgeConstraintName)
				indexChangeSet.EdgeConstraintsToAdd[requiredEdgeConstraintName] = requiredEdgeConstraint
			}
		}
	}

	return model.Graph{
		ID:   definition.ID,
		Name: definition.Name,
		Partitions: model.GraphPartitions{
			Node: requiredNodePartition,
			Edge: requiredEdgePartition,
		},
	}, s.assertGraphPartitionIndexes(definition.Partitions, indexChangeSet)
}

func (s Query) createGraphPartitions(definition model.Graph) (model.Graph, error) {
	var (
		nodePartitionName = model.NodePartitionTableName(definition.ID)
		edgePartitionName = model.EdgePartitionTableName(definition.ID)
	)

	if nodePartition, err := s.CreatePartitionTable(nodePartitionName, model.NodeTable, definition.ID); err != nil {
		return model.Graph{}, err
	} else {
		definition.Partitions.Node = nodePartition
	}

	if edgePartition, err := s.CreatePartitionTable(edgePartitionName, model.EdgeTable, definition.ID); err != nil {
		return model.Graph{}, err
	} else {
		definition.Partitions.Edge = edgePartition
	}

	return definition, nil
}

func (s Query) CreateGraph(schema graph.Graph) (model.Graph, error) {
	if definition, err := s.insertGraph(schema.Name); err != nil {
		return model.Graph{}, err
	} else if definition, err := s.createGraphPartitions(definition); err != nil {
		return model.Graph{}, err
	} else {
		return s.AssertGraph(schema, definition)
	}
}

func (s Query) InsertOrGetKind(kind graph.Kind) (int16, error) {
	var (
		kindID int16
		result = s.tx.Raw(sqlInsertKind, map[string]any{
			"name": kind.String(),
		})
	)

	defer result.Close()

	if !result.Next() {
		if err := result.Error(); err != nil {
			return -1, err
		}
		return -1, pgx.ErrNoRows
	}

	if err := result.Scan(&kindID); err != nil {
		return -1, err
	}

	// Autocommit may still fail while draining the command completion (for
	// example, a deferred constraint). Never advertise an ID before it commits.
	result.Close()
	return kindID, result.Error()
}
