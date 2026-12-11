package translate

import (
	"bytes"
	"fmt"

	"github.com/specterops/dawgs/cypher/models/cypher"
	cypherFormat "github.com/specterops/dawgs/cypher/models/cypher/format"
	"github.com/specterops/dawgs/cypher/models/walk"

	"github.com/specterops/dawgs/cypher/models"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/cypher/models/pgsql/optimize"
)

// BoundProjections pairs rendered select items with the identifiers they carry into the next frame.
type BoundProjections struct {
	// Items contains the SQL expressions emitted by the projection.
	Items pgsql.Projection

	// Bindings contains the scope bindings represented by Items.
	Bindings []*BoundIdentifier
}

// rewriteConstraintIdentifierReferences resolves constraint bindings through the preceding projection frame.
func rewriteConstraintIdentifierReferences(scope *Scope, frame *Frame, constraints []*Constraint) error {
	if frame.Previous == nil {
		return nil
	}

	for _, constraint := range constraints {
		if err := RewriteFrameBindings(scope, constraint.Expression); err != nil {
			return err
		}
	}

	return nil
}

// buildExternalProjection renders user-visible projection expressions and applies their requested aliases.
func buildExternalProjection(scope *Scope, projections []*Projection) (pgsql.Projection, error) {
	var sqlProjection pgsql.Projection

	for _, projection := range projections {
		switch typedProjectionExpression := projection.SelectItem.(type) {
		case pgsql.Identifier:
			alias := projection.Alias.Value

			if projectedBinding, bound := scope.Lookup(typedProjectionExpression); !bound {
				return nil, fmt.Errorf("invalid identifier: %s", typedProjectionExpression)
			} else {
				if !projection.Alias.Set {
					alias = projectedBinding.Alias.Value
				}

				if builtProjection, err := buildProjection(alias, projectedBinding, scope, projectedBinding.LastProjection); err != nil {
					return nil, err
				} else {
					for _, buildProjectionItem := range builtProjection {
						sqlProjection = append(sqlProjection, buildProjectionItem)
					}
				}
			}

		default:
			builtProjection := projection.SelectItem

			if projection.Alias.Set {
				builtProjection = &pgsql.AliasedExpression{
					Expression: builtProjection,
					Alias:      projection.Alias,
				}
			}

			sqlProjection = append(sqlProjection, builtProjection)
		}
	}

	if resolvedProjection, err := resolvePathCompositeFieldReferencesInProjection(scope, sqlProjection); err != nil {
		return nil, err
	} else {
		sqlProjection = resolvedProjection
	}

	if err := RewriteFrameBindings(scope, sqlProjection); err != nil {
		return nil, err
	}

	// Lastly, return the projections while rewriting the given constraints
	return sqlProjection, nil
}

// buildInternalProjection renders each distinct bound identifier required by an internal frame.
func buildInternalProjection(scope *Scope, projectedBindings []*BoundIdentifier) (BoundProjections, error) {
	var (
		boundProjections = BoundProjections{
			Bindings: projectedBindings,
		}
		projected = map[pgsql.Identifier]struct{}{}
	)

	for _, projectedBinding := range projectedBindings {
		if _, alreadyProjected := projected[projectedBinding.Identifier]; alreadyProjected {
			continue
		}

		projected[projectedBinding.Identifier] = struct{}{}

		// Build the identifier's projection
		if newSelectItems, err := buildProjection(projectedBinding.Identifier, projectedBinding, scope, projectedBinding.LastProjection); err != nil {
			return BoundProjections{}, err
		} else {
			boundProjections.Items = append(boundProjections.Items, newSelectItems...)
		}
	}

	if len(boundProjections.Items) == 0 {
		boundProjections.Items = append(boundProjections.Items, pgsql.NewLiteral(1, pgsql.Int))
	}

	// Lastly, return the projections while rewriting the given constraints
	return boundProjections, nil
}

// buildVisibleProjections renders the bindings known to the current scope frame.
func buildVisibleProjections(scope *Scope) (BoundProjections, error) {
	currentFrame := scope.CurrentFrame()

	if knownBindings, err := scope.LookupBindings(currentFrame.Known().Slice()...); err != nil {
		return BoundProjections{}, err
	} else {
		return buildInternalProjection(scope, knownBindings)
	}
}

// buildProjectionForExpansionPath projects an expansion's distance or accumulated edge-identifier path.
func buildProjectionForExpansionPath(alias pgsql.Identifier, projected *BoundIdentifier, scope *Scope, referenceFrame *Frame) ([]pgsql.SelectItem, error) {
	if projected.DistanceOnly {
		reference := scope.CurrentFrame().Binding.Identifier
		column := expansionDepth
		if projected.LastProjection != nil {
			reference = referenceFrame.Binding.Identifier
			column = projected.Identifier
		}
		return []pgsql.SelectItem{&pgsql.AliasedExpression{
			Expression: pgsql.CompoundIdentifier{reference, column},
			Alias:      pgsql.AsOptionalIdentifier(alias),
		}}, nil
	}

	if projected.LastProjection != nil {
		return []pgsql.SelectItem{
			&pgsql.AliasedExpression{
				Expression: pgsql.CompoundIdentifier{referenceFrame.Binding.Identifier, projected.Identifier},
				Alias:      pgsql.AsOptionalIdentifier(alias),
			},
		}, nil
	}

	return []pgsql.SelectItem{
		&pgsql.AliasedExpression{
			Expression: pgsql.CompoundIdentifier{scope.CurrentFrame().Binding.Identifier, pgsql.ColumnPath},
			Alias:      models.OptionalValue(alias),
		},
	}, nil
}

// concatenatePathCompositeParts joins ordered path fragments into one array expression.
func concatenatePathCompositeParts(parts []pgsql.Expression) pgsql.Expression {
	if len(parts) == 0 {
		return nil
	}

	joined := parts[0]
	for idx := 1; idx < len(parts); idx++ {
		joined = pgsql.NewBinaryExpression(joined, pgsql.OperatorConcatenate, parts[idx])
	}

	return joined
}

// bindingFrameReference returns the qualified reference to a binding in its latest projection frame.
func bindingFrameReference(scope *Scope, binding *BoundIdentifier) pgsql.CompoundIdentifier {
	frameIdentifier := scope.CurrentFrameBinding().Identifier
	if binding.LastProjection != nil {
		frameIdentifier = binding.LastProjection.Binding.Identifier
	}

	return pgsql.CompoundIdentifier{frameIdentifier, binding.Identifier}
}

// pathBindingReference resolves a path binding against its latest available frame.
func pathBindingReference(scope *Scope, binding *BoundIdentifier) pgsql.Expression {
	if binding.LastProjection != nil {
		return pgsql.CompoundIdentifier{binding.LastProjection.Binding.Identifier, binding.Identifier}
	}

	if frameBinding := scope.CurrentFrameBinding(); frameBinding != nil {
		return pgsql.CompoundIdentifier{frameBinding.Identifier, binding.Identifier}
	}

	return binding.Identifier
}

// pathCompositeReference returns a projected path value or constructs a composite from table columns.
func pathCompositeReference(scope *Scope, binding *BoundIdentifier, columns []pgsql.Identifier) pgsql.Expression {
	if binding.LastProjection != nil || scope.CurrentFrameBinding() != nil {
		return pathBindingReference(scope, binding)
	}

	values := make([]pgsql.Expression, len(columns))
	for idx, column := range columns {
		values[idx] = pgsql.CompoundIdentifier{binding.Identifier, column}
	}

	return pgsql.CompositeValue{
		Values:   values,
		DataType: bindingExpressionType(binding),
	}
}

// edgeCompositeValue constructs an edge composite from a table alias or row-valued expression.
func edgeCompositeValue(expression pgsql.Expression) pgsql.CompositeValue {
	value := pgsql.CompositeValue{
		DataType: pgsql.EdgeComposite,
	}

	for _, edgeTableColumn := range pgsql.EdgeTableColumns {
		switch typedExpression := expression.(type) {
		case pgsql.Identifier:
			value.Values = append(value.Values, pgsql.CompoundIdentifier{typedExpression, edgeTableColumn})
		default:
			value.Values = append(value.Values, pgsql.RowColumnReference{
				Identifier: expression,
				Column:     edgeTableColumn,
			})
		}
	}

	return value
}

// pathCompositeColumnReference addresses a column of either a projected path composite or its source table.
func pathCompositeColumnReference(scope *Scope, binding *BoundIdentifier, column pgsql.Identifier) pgsql.Expression {
	if binding.LastProjection != nil || scope.CurrentFrameBinding() != nil {
		return pgsql.RowColumnReference{
			Identifier: pathBindingReference(scope, binding),
			Column:     column,
		}
	}

	return pgsql.CompoundIdentifier{binding.Identifier, column}
}

// pathEdgeIDReference resolves the identifier of an edge used as a path component.
func pathEdgeIDReference(scope *Scope, binding *BoundIdentifier) pgsql.Expression {
	if binding.LastProjection != nil || scope.CurrentFrameBinding() != nil {
		return pathBindingReference(scope, binding)
	}

	return pgsql.CompoundIdentifier{binding.Identifier, pgsql.ColumnID}
}

// edgeArrayFromPathIDs creates a graph-scoped edge-array materializer for ordered edge identifiers.
func edgeArrayFromPathIDs(scope *Scope, pathIDs pgsql.Expression) *pgsql.EdgeArrayFromPathIDs {
	return &pgsql.EdgeArrayFromPathIDs{
		PathIDs: pathIDs,
		GraphID: pgsql.NewLiteral(scope.GraphID(), pgsql.Int4),
	}
}

// pathEdgeArrayExpression materializes one path-edge binding as an edge-composite array.
func pathEdgeArrayExpression(scope *Scope, edge *BoundIdentifier) pgsql.Expression {
	return edgeArrayFromPathIDs(scope, pgsql.ArrayLiteral{
		Values: []pgsql.Expression{
			pathEdgeIDReference(scope, edge),
		},
		CastType: pgsql.Int8Array,
	})
}

// expansionPathEdgeArrayExpression materializes an expansion's edge-identifier path as edge composites.
func expansionPathEdgeArrayExpression(scope *Scope, expansionPath *BoundIdentifier) (pgsql.Expression, error) {
	return edgeArrayFromPathIDs(scope, pathBindingReference(scope, expansionPath)), nil
}

// optionalOr combines two predicates while treating a nil operand as absent.
func optionalOr(leftOperand, rightOperand pgsql.Expression) pgsql.Expression {
	if leftOperand == nil {
		return rightOperand
	} else if rightOperand == nil {
		return leftOperand
	}

	return pgsql.NewBinaryExpression(leftOperand, pgsql.OperatorOr, rightOperand)
}

// expressionIsNull builds an SQL null test for an expression.
func expressionIsNull(expression pgsql.Expression) pgsql.Expression {
	return pgsql.NewBinaryExpression(expression, pgsql.OperatorIs, pgsql.NullLiteral())
}

// pathCompositeDependencyNullGuard returns the null test appropriate for a path component binding.
func pathCompositeDependencyNullGuard(scope *Scope, dependency *BoundIdentifier) pgsql.Expression {
	if dependency == nil {
		return nil
	}

	switch dependency.DataType {
	case pgsql.ExpansionPath, pgsql.PathComposite:
		return expressionIsNull(pathBindingReference(scope, dependency))

	case pgsql.EdgeComposite:
		return expressionIsNull(pathCompositeColumnReference(scope, dependency, pgsql.ColumnID))

	case pgsql.PathEdge:
		return expressionIsNull(pathEdgeIDReference(scope, dependency))

	case pgsql.NodeComposite, pgsql.ExpansionRootNode, pgsql.ExpansionTerminalNode:
		return expressionIsNull(pathCompositeColumnReference(scope, dependency, pgsql.ColumnID))

	default:
		return nil
	}
}

// nullGuardPathCompositeExpression yields SQL null instead of constructing a path when a dependency is null.
func nullGuardPathCompositeExpression(expression, nullGuard pgsql.Expression) pgsql.Expression {
	if nullGuard == nil {
		return expression
	}

	return pgsql.Case{
		Conditions: []pgsql.Expression{nullGuard},
		Then:       []pgsql.Expression{pgsql.NullLiteral()},
		Else:       expression,
	}
}

// reversePathCompositeExpressions reverses a slice of path composite references in place. It is
// used to restore original logical path order when materializing a path bound to an
// optimizer-reversed pattern.
func reversePathCompositeExpressions(expressions []pgsql.Expression) {
	for left, right := 0, len(expressions)-1; left < right; left, right = left+1, right-1 {
		expressions[left], expressions[right] = expressions[right], expressions[left]
	}
}

// expressionForPathComposite assembles a path value from complete paths, node composites, and ordered edge components.
func expressionForPathComposite(projected *BoundIdentifier, scope *Scope) (pgsql.Expression, error) {
	if projected.LastProjection != nil {
		return pgsql.CompoundIdentifier{projected.LastProjection.Binding.Identifier, projected.Identifier}, nil
	}

	var (
		edgeArrayReferences  []pgsql.Expression
		nodeReferences       []pgsql.Expression
		directNodeReferences []pgsql.Expression
		directEdgeReferences []pgsql.Expression
		allRawPathIDParts    []pgsql.Expression
		seenExpansionPath    = false
		seenPathEdge         = false
		seenDirectEdge       = false
		directPath           pgsql.Expression
		nullGuard            pgsql.Expression
		pendingPathIDParts   []pgsql.Expression
	)

	flushPathIDParts := func() {
		if len(pendingPathIDParts) == 0 {
			return
		}

		edgeArrayReferences = append(edgeArrayReferences, edgeArrayFromPathIDs(
			scope,
			concatenatePathCompositeParts(pendingPathIDParts),
		))
		pendingPathIDParts = nil
	}

	// Path composite components are encoded as dependencies on the bound identifier representing the
	// path. This is not ideal as it escapes normal translation flow as driven by the structure of the
	// originating cypher AST.
	for _, dependency := range projected.Dependencies {
		nullGuard = optionalOr(nullGuard, pathCompositeDependencyNullGuard(scope, dependency))

		switch dependency.DataType {
		case pgsql.PathComposite:
			if directPath != nil {
				return nil, fmt.Errorf("path rendering contains multiple complete path dependencies")
			}
			directPath = pathBindingReference(scope, dependency)

		case pgsql.ExpansionPath:
			seenExpansionPath = true
			pathIDs := pathBindingReference(scope, dependency)
			pendingPathIDParts = append(pendingPathIDParts, pathIDs)
			allRawPathIDParts = append(allRawPathIDParts, pathIDs)

		case pgsql.EdgeComposite:
			seenDirectEdge = true
			flushPathIDParts()
			directEdgeReference := pathCompositeReference(scope, dependency, pgsql.EdgeTableColumns)

			directEdgeReferences = append(directEdgeReferences, directEdgeReference)
			edgeArrayReferences = append(edgeArrayReferences, pgsql.ArrayLiteral{
				Values:   []pgsql.Expression{directEdgeReference},
				CastType: pgsql.EdgeCompositeArray,
			})

		case pgsql.PathEdge:
			seenPathEdge = true
			pathIDs := pgsql.ArrayLiteral{
				Values:   []pgsql.Expression{pathEdgeIDReference(scope, dependency)},
				CastType: pgsql.Int8Array,
			}
			pendingPathIDParts = append(pendingPathIDParts, pathIDs)
			allRawPathIDParts = append(allRawPathIDParts, pathIDs)

		case pgsql.NodeComposite, pgsql.ExpansionRootNode, pgsql.ExpansionTerminalNode:
			directNodeReferences = append(directNodeReferences, pathCompositeReference(scope, dependency, pgsql.NodeTableColumns))
			nodeReferences = append(nodeReferences, pathCompositeColumnReference(scope, dependency, pgsql.ColumnID))

		default:
			return nil, fmt.Errorf("unsupported type for path rendering: %s", dependency.DataType)
		}
	}
	flushPathIDParts()
	if directPath != nil {
		if seenExpansionPath || seenPathEdge || seenDirectEdge {
			return nil, fmt.Errorf("complete path dependency cannot be mixed with edge path components")
		}
		return nullGuardPathCompositeExpression(directPath, nullGuard), nil
	}

	// The optimizer reversed the originating pattern so the traversal could be driven from the
	// more selective terminal endpoint. The path dependencies were therefore accumulated in
	// reversed physical order. Restore the original left-to-right logical order by reversing the
	// assembled cross-segment references. Within-expansion edge order is already restored by the
	// expansion step's PathReversed flag.
	if projected.PathDirectionReversed {
		reversePathCompositeExpressions(edgeArrayReferences)
		reversePathCompositeExpressions(allRawPathIDParts)
		reversePathCompositeExpressions(nodeReferences)
		reversePathCompositeExpressions(directNodeReferences)
		reversePathCompositeExpressions(directEdgeReferences)
	}

	// Direct, non-expansion path bindings already have their node and edge composites in scope. Keep
	// those explicit components instead of reconstructing the path from edge IDs: this preserves path
	// order and duplicate nodes, and it also works for rows produced by data-modifying CTEs where
	// re-reading node/edge tables in the same statement may not see the RETURNING values.
	if !seenExpansionPath && !seenPathEdge && len(directNodeReferences) > 0 {
		return nullGuardPathCompositeExpression(pgsql.CompositeValue{
			DataType: pgsql.PathComposite,
			Values: []pgsql.Expression{
				pgsql.ArrayLiteral{
					Values:   directNodeReferences,
					CastType: pgsql.NodeCompositeArray,
				},
				pgsql.ArrayLiteral{
					Values:   directEdgeReferences,
					CastType: pgsql.EdgeCompositeArray,
				},
			},
		}, nullGuard), nil
	}

	if seenExpansionPath || seenPathEdge {
		if len(directNodeReferences) == 0 {
			return nil, fmt.Errorf("expansion path %s does not contain a root node reference", projected.Identifier)
		}

		knownNodes := pgsql.ArrayLiteral{
			Values:   directNodeReferences,
			CastType: pgsql.NodeCompositeArray,
		}

		// Read expansions carry edge IDs in path order. When every edge
		// component is still an ID, let the graph-scoped linear materializer
		// hydrate and walk the stream once. A direct edge composite indicates a
		// mixed or mutation-returning path and retains the conservative generic
		// materializer below.
		if !seenDirectEdge {
			pathIDs := concatenatePathCompositeParts(allRawPathIDParts)
			if pathIDs == nil {
				pathIDs = pgsql.ArrayLiteral{CastType: pgsql.Int8Array}
			}

			return nullGuardPathCompositeExpression(pgsql.FunctionCall{
				Function: pgsql.FunctionOrderedEdgeIDsToPath,
				Parameters: []pgsql.Expression{
					pgsql.NewLiteral(scope.GraphID(), pgsql.Int4),
					directNodeReferences[0],
					pathIDs,
					knownNodes,
				},
				CastType: pgsql.PathComposite,
			}, nullGuard), nil
		}

		edgeArrayExpression := concatenatePathCompositeParts(edgeArrayReferences)
		if edgeArrayExpression == nil {
			edgeArrayExpression = pgsql.ArrayLiteral{CastType: pgsql.EdgeCompositeArray}
		}

		return nullGuardPathCompositeExpression(pgsql.FunctionCall{
			Function: pgsql.FunctionOrderedEdgesToPath,
			Parameters: []pgsql.Expression{
				pgsql.NewLiteral(scope.GraphID(), pgsql.Int4),
				directNodeReferences[0],
				edgeArrayExpression,
				knownNodes,
			},
			CastType: pgsql.PathComposite,
		}, nullGuard), nil
	} else if len(nodeReferences) > 0 {
		return nullGuardPathCompositeExpression(pgsql.FunctionCall{
			Function: pgsql.FunctionNodesToPath,
			Parameters: []pgsql.Expression{
				pgsql.NewLiteral(scope.GraphID(), pgsql.Int4),
				pgsql.Variadic{
					Expression: pgsql.ArrayLiteral{
						Values:   nodeReferences,
						CastType: pgsql.Int8Array,
					},
				},
			},
			CastType: pgsql.PathComposite,
		}, nullGuard), nil
	}

	return nil, fmt.Errorf("path variable does not contain valid components")
}

// buildProjectionForPathComposite projects either a path's distance or its assembled composite value.
func buildProjectionForPathComposite(alias pgsql.Identifier, projected *BoundIdentifier, scope *Scope) ([]pgsql.SelectItem, error) {
	if projected.DistanceOnly {
		reference := scope.CurrentFrame().Binding.Identifier
		column := expansionDepth
		if projected.LastProjection != nil {
			reference = projected.LastProjection.Binding.Identifier
			column = projected.Identifier
		}
		return []pgsql.SelectItem{&pgsql.AliasedExpression{
			Expression: pgsql.CompoundIdentifier{reference, column},
			Alias:      pgsql.AsOptionalIdentifier(alias),
		}}, nil
	}

	if expression, err := expressionForPathComposite(projected, scope); err != nil {
		return nil, err
	} else {
		return []pgsql.SelectItem{
			&pgsql.AliasedExpression{
				Expression: expression,
				Alias:      pgsql.AsOptionalIdentifier(alias),
			},
		}, nil
	}
}

// buildProjectionForExpansionNode projects an expansion endpoint as an identifier or hydrated node composite.
func buildProjectionForExpansionNode(alias pgsql.Identifier, projected *BoundIdentifier, referenceFrame *Frame) ([]pgsql.SelectItem, error) {
	if projected.IDOnly {
		var expression pgsql.Expression = pgsql.CompoundIdentifier{projected.Identifier, pgsql.ColumnID}
		if projected.LastProjection != nil {
			expression = pgsql.CompoundIdentifier{referenceFrame.Binding.Identifier, projected.Identifier}
		}

		return []pgsql.SelectItem{&pgsql.AliasedExpression{
			Expression: expression,
			Alias:      pgsql.AsOptionalIdentifier(alias),
		}}, nil
	}

	if projected.LastProjection != nil {
		return []pgsql.SelectItem{
			&pgsql.AliasedExpression{
				Expression: pgsql.CompoundIdentifier{referenceFrame.Binding.Identifier, projected.Identifier},
				Alias:      pgsql.AsOptionalIdentifier(alias),
			},
		}, nil
	}

	value := pgsql.CompositeValue{
		DataType: pgsql.NodeComposite,
	}

	for _, nodeTableColumn := range pgsql.NodeTableColumns {
		value.Values = append(value.Values, pgsql.CompoundIdentifier{projected.Identifier, nodeTableColumn})
	}

	// Change the type to the node composite now that this is projected
	projected.DataType = pgsql.NodeComposite

	// Create a new final projection that's aliased to the visible binding's identifier
	return []pgsql.SelectItem{
		&pgsql.AliasedExpression{
			Expression: value,
			Alias:      pgsql.AsOptionalIdentifier(alias),
		},
	}, nil
}

// buildProjectionForNodeComposite projects an existing node binding as an identifier or node composite.
func buildProjectionForNodeComposite(alias pgsql.Identifier, projected *BoundIdentifier, referenceFrame *Frame) ([]pgsql.SelectItem, error) {
	if projected.IDOnly {
		var expression pgsql.Expression = pgsql.CompoundIdentifier{projected.Identifier, pgsql.ColumnID}
		if projected.LastProjection != nil {
			expression = pgsql.CompoundIdentifier{referenceFrame.Binding.Identifier, projected.Identifier}
		}

		return []pgsql.SelectItem{&pgsql.AliasedExpression{
			Expression: expression,
			Alias:      pgsql.AsOptionalIdentifier(alias),
		}}, nil
	}

	if projected.LastProjection != nil {
		return []pgsql.SelectItem{
			&pgsql.AliasedExpression{
				Expression: pgsql.CompoundIdentifier{referenceFrame.Binding.Identifier, projected.Identifier},
				Alias:      pgsql.AsOptionalIdentifier(alias),
			},
		}, nil
	}

	value := pgsql.CompositeValue{
		DataType: pgsql.NodeComposite,
	}

	for _, nodeTableColumn := range pgsql.NodeTableColumns {
		value.Values = append(value.Values, pgsql.CompoundIdentifier{projected.Identifier, nodeTableColumn})
	}

	// Create a new final projection that's aliased to the visible binding's identifier
	return []pgsql.SelectItem{
		&pgsql.AliasedExpression{
			Expression: value,
			Alias:      pgsql.AsOptionalIdentifier(alias),
		},
	}, nil
}

// buildProjectionForExpansionEdge materializes an expansion path's edge identifiers as edge composites.
func buildProjectionForExpansionEdge(alias pgsql.Identifier, projected *BoundIdentifier, scope *Scope) ([]pgsql.SelectItem, error) {
	// The projected relationship list remains an array in subsequent frames.
	projected.DataType = pgsql.EdgeCompositeArray

	// Create a new final projection that's aliased to the visible binding's identifier
	return []pgsql.SelectItem{
		&pgsql.AliasedExpression{
			Expression: edgeArrayFromPathIDs(scope, pgsql.CompoundIdentifier{
				scope.CurrentFrame().Binding.Identifier,
				pgsql.ColumnPath,
			}),
			Alias: pgsql.AsOptionalIdentifier(alias),
		},
	}, nil
}

// buildProjectionForEdgeComposite projects an edge binding from its latest frame or source columns.
func buildProjectionForEdgeComposite(alias pgsql.Identifier, projected *BoundIdentifier, referenceFrame *Frame) ([]pgsql.SelectItem, error) {
	if projected.LastProjection != nil {
		return []pgsql.SelectItem{
			&pgsql.AliasedExpression{
				Expression: pgsql.CompoundIdentifier{referenceFrame.Binding.Identifier, projected.Identifier},
				Alias:      pgsql.AsOptionalIdentifier(alias),
			},
		}, nil
	}

	// Create a new final projection that's aliased to the visible binding's identifier
	return []pgsql.SelectItem{
		&pgsql.AliasedExpression{
			Expression: edgeCompositeValue(projected.Identifier),
			Alias:      pgsql.AsOptionalIdentifier(alias),
		},
	}, nil
}

// buildProjectionForPathEdge projects the identifier carried by a single-edge path component.
func buildProjectionForPathEdge(alias pgsql.Identifier, projected *BoundIdentifier, referenceFrame *Frame) ([]pgsql.SelectItem, error) {
	effectiveReferenceFrame := referenceFrame

	var expression pgsql.Expression

	if projected.LastProjection != nil {
		if effectiveReferenceFrame == nil {
			effectiveReferenceFrame = projected.LastProjection
		}

		expression = pgsql.CompoundIdentifier{effectiveReferenceFrame.Binding.Identifier, projected.Identifier}
	} else {
		expression = pgsql.CompoundIdentifier{projected.Identifier, pgsql.ColumnID}
	}

	return []pgsql.SelectItem{
		&pgsql.AliasedExpression{
			Expression: expression,
			Alias:      pgsql.AsOptionalIdentifier(alias),
		},
	}, nil
}

// buildProjection dispatches a bound identifier to the projection form required by its data type.
func buildProjection(alias pgsql.Identifier, projected *BoundIdentifier, scope *Scope, referenceFrame *Frame) ([]pgsql.SelectItem, error) {
	if projected.DistanceOnly {
		reference := scope.CurrentFrame().Binding.Identifier
		column := expansionDepth
		if projected.LastProjection != nil {
			reference = referenceFrame.Binding.Identifier
			column = projected.Identifier
		}
		return []pgsql.SelectItem{&pgsql.AliasedExpression{
			Expression: pgsql.CompoundIdentifier{reference, column},
			Alias:      pgsql.AsOptionalIdentifier(alias),
		}}, nil
	}

	switch projected.DataType {
	case pgsql.ExpansionPath:
		return buildProjectionForExpansionPath(alias, projected, scope, referenceFrame)

	case pgsql.PathComposite:
		return buildProjectionForPathComposite(alias, projected, scope)

	case pgsql.ExpansionRootNode, pgsql.ExpansionTerminalNode:
		return buildProjectionForExpansionNode(alias, projected, referenceFrame)

	case pgsql.NodeComposite:
		return buildProjectionForNodeComposite(alias, projected, referenceFrame)

	case pgsql.ExpansionEdge:
		return buildProjectionForExpansionEdge(alias, projected, scope)

	case pgsql.EdgeComposite:
		return buildProjectionForEdgeComposite(alias, projected, referenceFrame)

	case pgsql.PathEdge:
		return buildProjectionForPathEdge(alias, projected, referenceFrame)

	default:
		// If this isn't a type that requires a unique projection, reflect the identifier as-is with its alias
		var expression pgsql.Expression
		if referenceFrame != nil {
			expression = pgsql.CompoundIdentifier{referenceFrame.Binding.Identifier, projected.Identifier}
		} else {
			expression = projected.Identifier
		}

		return []pgsql.SelectItem{
			&pgsql.AliasedExpression{
				Expression: expression,
				Alias:      pgsql.AsOptionalIdentifier(alias),
			},
		}, nil
	}
}

// buildInlineProjection renders a query part's prepared expressions directly into a select statement.
func (s *Translator) buildInlineProjection(part *QueryPart) (pgsql.Select, error) {
	sqlSelect := pgsql.Select{
		Distinct: part.projections.Distinct,
		Where:    part.projections.Constraints,
	}

	// If there's a projection frame set, some additional negotiation is required to identify which frame the
	// from-statement should be written to. Some of this would be better figured out during the translation
	// of the projection where query scope and other components are not yet fully translated.
	if part.projections.Frame != nil && !part.projections.Frame.Synthetic {
		// Look up to see if there are CTE expressions registered. If there are then it is likely
		// there was a projection between this CTE and the previous multipart query part
		hasCTEs := part.Model.CommonTableExpressions != nil && len(part.Model.CommonTableExpressions.Expressions) > 0

		sourceFrame := part.projections.Frame
		if sourceFrame == part.Frame || (part.Frame.Previous != nil && !hasCTEs) {
			sourceFrame = part.Frame.Previous
		}
		if sourceFrame != nil {
			sqlSelect.From = []pgsql.FromClause{{
				Source: sourceFrame.Binding.Identifier,
			}}
		}
	}

	sqlSelect.From = append(sqlSelect.From, unwindFromClauses(part.ConsumeUnwindClauses())...)

	for _, projection := range part.projections.Items {
		builtProjection := projection.SelectItem

		if projection.Alias.Set {
			builtProjection = &pgsql.AliasedExpression{
				Expression: builtProjection,
				Alias:      projection.Alias,
			}
		}

		sqlSelect.Projection = append(sqlSelect.Projection, builtProjection)
	}

	if len(part.projections.GroupBy) > 0 {
		for _, groupBy := range part.projections.GroupBy {
			sqlSelect.GroupBy = append(sqlSelect.GroupBy, groupBy)
		}
	}

	if resolvedWhere, err := resolvePathCompositeFieldReferences(s.scope, sqlSelect.Where); err != nil {
		return pgsql.Select{}, err
	} else {
		sqlSelect.Where = resolvedWhere
	}

	if resolvedProjection, err := resolvePathCompositeFieldReferencesInProjection(s.scope, sqlSelect.Projection); err != nil {
		return pgsql.Select{}, err
	} else {
		sqlSelect.Projection = resolvedProjection
	}

	return sqlSelect, nil
}

// collectProjectionFromFrames collects the frame sources required by projected bindings and path dependencies.
func (s *Translator) collectProjectionFromFrames(projections []*Projection) []pgsql.FromClause {
	fromClauseBuilder := NewFromClauseBuilder()

	for _, projection := range projections {
		identExpr, ok := projection.SelectItem.(pgsql.Identifier)
		if !ok {
			continue
		}

		binding, bound := s.scope.Lookup(identExpr)
		if !bound {
			continue
		}

		if binding.LastProjection != nil {
			fromClauseBuilder.AddBinding(binding)
		} else if binding.DataType == pgsql.PathComposite {
			for _, dep := range binding.Dependencies {
				fromClauseBuilder.AddBinding(dep)
			}
		}
	}

	if len(fromClauseBuilder.Clauses()) == 0 {
		if currentFrame := s.scope.CurrentFrame(); currentFrame != nil && !currentFrame.Synthetic {
			fromClauseBuilder.AddIdentifier(currentFrame.Binding.Identifier)
		}
	}

	return fromClauseBuilder.Clauses()
}

// countLimitPushdownShortestPathHarnessCalls counts eligible shortest-path harness calls throughout a query's CTE tree.
func countLimitPushdownShortestPathHarnessCalls(query pgsql.Query) int {
	var count int

	if query.CommonTableExpressions != nil {
		for _, cte := range query.CommonTableExpressions.Expressions {
			count += countLimitPushdownShortestPathHarnessCalls(cte.Query)
		}
	}

	if selectBody, isSelect := query.Body.(pgsql.Select); isSelect {
		for _, fromClause := range selectBody.From {
			if functionCall, isFunctionCall := fromClause.Source.(pgsql.FunctionCall); isFunctionCall &&
				isLimitPushdownShortestPathHarness(functionCall.Function) {
				count += 1
			}
		}
	}

	return count
}

// isLimitPushdownShortestPathHarness reports whether a function accepts the shortest-path limit parameter.
func isLimitPushdownShortestPathHarness(function pgsql.Identifier) bool {
	return function == pgsql.FunctionUnidirectionalSPHarness || function == pgsql.FunctionBidirectionalSPHarness
}

// appendLimitToShortestPathHarness passes a limit to each eligible harness and bounds its containing function scan.
func appendLimitToShortestPathHarness(query *pgsql.Query, limit pgsql.Expression) {
	if query.CommonTableExpressions != nil {
		for idx := range query.CommonTableExpressions.Expressions {
			appendLimitToShortestPathHarness(&query.CommonTableExpressions.Expressions[idx].Query, limit)
		}
	}

	if selectBody, isSelect := query.Body.(pgsql.Select); isSelect {
		containsHarness := false
		for idx := range selectBody.From {
			if functionCall, isFunctionCall := selectBody.From[idx].Source.(pgsql.FunctionCall); isFunctionCall &&
				isLimitPushdownShortestPathHarness(functionCall.Function) {
				// The shortest-path harness accepts an optional path_limit. Passing
				// the query LIMIT here lets the BFS stop before producing rows the
				// outer query will discard.
				functionCall.Parameters = append(functionCall.Parameters, pgsql.NewTypeCast(limit, pgsql.Int8))
				selectBody.From[idx].Source = functionCall
				containsHarness = true
			}
		}

		query.Body = selectBody
		if containsHarness {
			// Keep the internal limit so the BFS can stop early, and also bound
			// the containing FunctionScan so downstream planning sees the same
			// cardinality ceiling. In particular, LIMIT 0 must prevent invoking
			// the harness because the harness uses zero to mean "unlimited".
			query.Limit = limit
		}
	}
}

// selectContainsAggregate reports whether a select body contains an aggregate function call.
func selectContainsAggregate(selectBody pgsql.Select) bool {
	containsAggregate := false

	if err := walk.PgSQL(selectBody, walk.NewSimpleVisitor[pgsql.SyntaxNode](func(node pgsql.SyntaxNode, errorHandler walk.VisitorHandler) {
		if functionCall, isFunctionCall := node.(pgsql.FunctionCall); isFunctionCall && pgsql.IsAggregateFunction(functionCall.Function) {
			containsAggregate = true
		}
	})); err != nil {
		return true
	}

	return containsAggregate
}

// compoundIdentifierEqual reports whether two qualified identifiers contain the same components.
func compoundIdentifierEqual(left, right pgsql.CompoundIdentifier) bool {
	if len(left) != len(right) {
		return false
	}

	for idx := range left {
		if left[idx] != right[idx] {
			return false
		}
	}

	return true
}

// directShortestPathHarnessFrame returns the sole CTE that directly invokes an eligible shortest-path harness.
func directShortestPathHarnessFrame(query pgsql.Query) (pgsql.Identifier, bool) {
	if query.CommonTableExpressions == nil {
		return "", false
	}

	var harnessFrame pgsql.Identifier

	for _, cte := range query.CommonTableExpressions.Expressions {
		selectBody, isSelect := cte.Query.Body.(pgsql.Select)
		if !isSelect {
			continue
		}

		for _, fromClause := range selectBody.From {
			if functionCall, isFunctionCall := fromClause.Source.(pgsql.FunctionCall); isFunctionCall &&
				isLimitPushdownShortestPathHarness(functionCall.Function) {
				if harnessFrame != "" {
					return "", false
				}

				harnessFrame = cte.Alias.Name
			}
		}
	}

	return harnessFrame, harnessFrame != ""
}

// isCompoundIdentifierOperand reports whether an expression is the requested qualified identifier.
func isCompoundIdentifierOperand(expression pgsql.Expression, identifier pgsql.CompoundIdentifier) bool {
	compoundIdentifier, isCompoundIdentifier := unwrapParenthetical(expression).(pgsql.CompoundIdentifier)
	return isCompoundIdentifier && compoundIdentifierEqual(compoundIdentifier, identifier)
}

// isEqualityBetweenCompoundIdentifiers recognizes equality between two qualified identifiers in either order.
func isEqualityBetweenCompoundIdentifiers(expression pgsql.Expression, left, right pgsql.CompoundIdentifier) bool {
	binaryExpression, isBinaryExpression := unwrapParenthetical(expression).(*pgsql.BinaryExpression)
	if !isBinaryExpression || binaryExpression.Operator != pgsql.OperatorEquals {
		return false
	}

	return (isCompoundIdentifierOperand(binaryExpression.LOperand, left) && isCompoundIdentifierOperand(binaryExpression.ROperand, right)) ||
		(isCompoundIdentifierOperand(binaryExpression.LOperand, right) && isCompoundIdentifierOperand(binaryExpression.ROperand, left))
}

// expansionEndpointJoin identifies a node-table join to the root or terminal column of a harness frame.
func expansionEndpointJoin(join pgsql.Join, harnessFrame pgsql.Identifier) (pgsql.Identifier, pgsql.Identifier, bool) {
	tableReference, isTableReference := join.Table.(pgsql.TableReference)
	if !isTableReference ||
		!tableReference.Binding.Set ||
		!compoundIdentifierEqual(tableReference.Name, pgsql.TableNode.AsCompoundIdentifier()) {
		return "", "", false
	}

	var (
		nodeAlias = tableReference.Binding.Value
		nodeID    = pgsql.CompoundIdentifier{nodeAlias, pgsql.ColumnID}
		rootID    = pgsql.CompoundIdentifier{harnessFrame, expansionRootID}
		nextID    = pgsql.CompoundIdentifier{harnessFrame, expansionNextID}
	)

	if isEqualityBetweenCompoundIdentifiers(join.JoinOperator.Constraint, nodeID, rootID) {
		return nodeAlias, expansionRootID, true
	}

	if isEqualityBetweenCompoundIdentifiers(join.JoinOperator.Constraint, nodeID, nextID) {
		return nodeAlias, expansionNextID, true
	}

	return "", "", false
}

// shortestPathEndpointAliases finds distinct node aliases joined to a shortest-path harness's root and terminal columns.
func shortestPathEndpointAliases(query pgsql.Query) (pgsql.Identifier, pgsql.Identifier, bool) {
	harnessFrame, hasHarnessFrame := directShortestPathHarnessFrame(query)
	if !hasHarnessFrame {
		return "", "", false
	}

	selectBody, isSelect := query.Body.(pgsql.Select)
	if !isSelect {
		return "", "", false
	}

	var rootAlias, terminalAlias pgsql.Identifier

	for _, fromClause := range selectBody.From {
		for _, join := range fromClause.Joins {
			if nodeAlias, expansionColumn, isEndpointJoin := expansionEndpointJoin(join, harnessFrame); isEndpointJoin {
				switch expansionColumn {
				case expansionRootID:
					rootAlias = nodeAlias
				case expansionNextID:
					terminalAlias = nodeAlias
				}
			}
		}
	}

	return rootAlias, terminalAlias, rootAlias != "" && terminalAlias != "" && rootAlias != terminalAlias
}

// harnessEndpointColumn recognizes a root or terminal identifier column belonging to a harness frame.
func harnessEndpointColumn(expression pgsql.Expression, harnessFrame pgsql.Identifier) (pgsql.Identifier, bool) {
	compoundIdentifier, isCompoundIdentifier := unwrapParenthetical(expression).(pgsql.CompoundIdentifier)
	if !isCompoundIdentifier ||
		len(compoundIdentifier) != 2 ||
		compoundIdentifier[0] != harnessFrame ||
		(compoundIdentifier[1] != expansionRootID && compoundIdentifier[1] != expansionNextID) {
		return "", false
	}

	return compoundIdentifier[1], true
}

// rowIDReferenceAlias extracts the row alias named by a composite identifier-field reference.
func rowIDReferenceAlias(expression pgsql.Expression) (pgsql.Identifier, bool) {
	rowColumnReference, isRowColumnReference := unwrapParenthetical(expression).(pgsql.RowColumnReference)
	if !isRowColumnReference || rowColumnReference.Column != pgsql.ColumnID {
		return "", false
	}

	compoundIdentifier, isCompoundIdentifier := unwrapParenthetical(rowColumnReference.Identifier).(pgsql.CompoundIdentifier)
	if !isCompoundIdentifier || len(compoundIdentifier) != 2 {
		return "", false
	}

	return compoundIdentifier[1], true
}

// sourceAliasMatchesEndpointColumn reports whether a source alias corresponds to a harness endpoint column.
func sourceAliasMatchesEndpointColumn(sourceAlias, endpointColumn, rootAlias, terminalAlias pgsql.Identifier) bool {
	switch endpointColumn {
	case expansionRootID:
		return sourceAlias == rootAlias
	case expansionNextID:
		return sourceAlias == terminalAlias
	default:
		return false
	}
}

// isBoundEndpointProjectionConstraint recognizes a shape-preserving equality between a harness endpoint and its node alias.
func isBoundEndpointProjectionConstraint(expression pgsql.Expression, harnessFrame, rootAlias, terminalAlias pgsql.Identifier) bool {
	binaryExpression, isBinaryExpression := unwrapParenthetical(expression).(*pgsql.BinaryExpression)
	if !isBinaryExpression || binaryExpression.Operator != pgsql.OperatorEquals {
		return false
	}

	leftEndpointColumn, leftIsEndpoint := harnessEndpointColumn(binaryExpression.LOperand, harnessFrame)
	rightEndpointColumn, rightIsEndpoint := harnessEndpointColumn(binaryExpression.ROperand, harnessFrame)
	leftSourceAlias, leftIsRowIDReference := rowIDReferenceAlias(binaryExpression.LOperand)
	rightSourceAlias, rightIsRowIDReference := rowIDReferenceAlias(binaryExpression.ROperand)

	return (leftIsEndpoint && rightIsRowIDReference && sourceAliasMatchesEndpointColumn(rightSourceAlias, leftEndpointColumn, rootAlias, terminalAlias)) ||
		(rightIsEndpoint && leftIsRowIDReference && sourceAliasMatchesEndpointColumn(leftSourceAlias, rightEndpointColumn, rootAlias, terminalAlias))
}

// shortestPathSourceWhereTransparent reports whether a source CTE filters only by endpoint projection equalities.
func shortestPathSourceWhereTransparent(query pgsql.Query, rootAlias, terminalAlias pgsql.Identifier) bool {
	harnessFrame, hasHarnessFrame := directShortestPathHarnessFrame(query)
	if !hasHarnessFrame {
		return false
	}

	selectBody, isSelect := query.Body.(pgsql.Select)
	if !isSelect {
		return false
	}

	if selectBody.Where == nil {
		return true
	}

	// The source CTE may add equality predicates that tie endpoint node aliases
	// back to the harness frame. Those are shape-preserving and do not affect
	// whether LIMIT may be pushed into the harness.
	for _, term := range flattenConjunction(unwrapParenthetical(selectBody.Where)) {
		if !isBoundEndpointProjectionConstraint(term, harnessFrame, rootAlias, terminalAlias) {
			return false
		}
	}

	return true
}

// endpointIDReference extracts an endpoint alias from an identifier-field reference in the source frame.
func endpointIDReference(expression pgsql.Expression, sourceFrame pgsql.Identifier) (pgsql.Identifier, bool) {
	rowColumnReference, isRowColumnReference := unwrapParenthetical(expression).(pgsql.RowColumnReference)
	compoundIdentifier, isCompoundIdentifier := unwrapParenthetical(rowColumnReference.Identifier).(pgsql.CompoundIdentifier)
	if !isRowColumnReference ||
		!isCompoundIdentifier ||
		rowColumnReference.Column != pgsql.ColumnID ||
		len(compoundIdentifier) != 2 ||
		compoundIdentifier[0] != sourceFrame {
		return "", false
	}

	return compoundIdentifier[1], true
}

// isEndpointAliasPair reports whether two aliases are the root and terminal aliases in either order.
func isEndpointAliasPair(leftAlias, rightAlias, rootAlias, terminalAlias pgsql.Identifier) bool {
	return (leftAlias == rootAlias && rightAlias == terminalAlias) ||
		(leftAlias == terminalAlias && rightAlias == rootAlias)
}

// isEndpointInequality recognizes a non-equality predicate between the source frame's root and terminal identifiers.
func isEndpointInequality(expression pgsql.Expression, sourceFrame, rootAlias, terminalAlias pgsql.Identifier) bool {
	binaryExpression, isBinaryExpression := unwrapParenthetical(expression).(*pgsql.BinaryExpression)
	if !isBinaryExpression ||
		!binaryExpression.Operator.IsIn(pgsql.OperatorNotEquals, pgsql.OperatorCypherNotEquals) {
		return false
	}

	leftAlias, hasLeftAlias := endpointIDReference(binaryExpression.LOperand, sourceFrame)
	rightAlias, hasRightAlias := endpointIDReference(binaryExpression.ROperand, sourceFrame)

	return hasLeftAlias && hasRightAlias && isEndpointAliasPair(leftAlias, rightAlias, rootAlias, terminalAlias)
}

// shortestPathLimitPushdownTransparentWhere permits only the endpoint anti-reflexive predicate above a transparent source CTE.
func shortestPathLimitPushdownTransparentWhere(currentPart *QueryPart, sourceFrame pgsql.Identifier, where pgsql.Expression) bool {
	if where == nil {
		return true
	}

	sourceCTE := findCTE(currentPart.Model, sourceFrame)
	if sourceCTE == nil {
		return false
	}

	rootAlias, terminalAlias, hasEndpointAliases := shortestPathEndpointAliases(sourceCTE.Query)
	if !hasEndpointAliases || !shortestPathSourceWhereTransparent(sourceCTE.Query, rootAlias, terminalAlias) {
		return false
	}

	// After the source CTE is known to be transparent, the final tail WHERE may
	// only contain the endpoint anti-reflexive predicate. Pushing LIMIT through
	// arbitrary filters could drop shorter paths that would have survived later.
	for _, term := range flattenConjunction(unwrapParenthetical(where)) {
		if !isEndpointInequality(term, sourceFrame, rootAlias, terminalAlias) {
			return false
		}
	}

	return true
}

// limitPushdownTailSource returns the sole pass-through source CTE when the tail select preserves limit semantics.
func limitPushdownTailSource(currentPart *QueryPart, tailSelect pgsql.Select) (pgsql.Identifier, bool) {
	// Keep this intentionally narrow: LIMIT can move into the harness only when
	// the tail SELECT is a simple pass-through over one shortest-path CTE. Sorts,
	// grouping, aggregation, DISTINCT, SKIP, and writes all change which rows the
	// outer LIMIT would observe.
	if currentPart.Limit == nil ||
		currentPart.Skip != nil ||
		len(currentPart.SortItems) > 0 ||
		currentPart.numReadingClauses != 1 ||
		currentPart.numUpdatingClauses > 0 ||
		currentPart.HasMutations() ||
		currentPart.HasDeletions() {
		return "", false
	}

	if currentPart.projections != nil && currentPart.projections.Distinct {
		return "", false
	}

	if len(tailSelect.GroupBy) > 0 || tailSelect.Having != nil {
		return "", false
	}

	if selectContainsAggregate(tailSelect) {
		return "", false
	}

	if len(tailSelect.From) != 1 || len(tailSelect.From[0].Joins) > 0 {
		return "", false
	}

	tableReference, finalSourceIsCTE := tailSelect.From[0].Source.(pgsql.TableReference)
	if !finalSourceIsCTE || len(tableReference.Name) != 1 {
		return "", false
	}

	sourceFrame := tableReference.Name.Root()
	if !shortestPathLimitPushdownTransparentWhere(currentPart, sourceFrame, tailSelect.Where) {
		return "", false
	}

	return sourceFrame, true
}

// pushDownShortestPathLimit moves an outer limit into a single eligible shortest-path harness call.
func pushDownShortestPathLimit(currentPart *QueryPart, tailSelect pgsql.Select) bool {
	sourceFrame, canPushDown := limitPushdownTailSource(currentPart, tailSelect)
	if !canPushDown {
		return false
	}

	if sourceCTE := findCTE(currentPart.Model, sourceFrame); sourceCTE != nil &&
		currentPart.CanPushDownLimitTo(sourceFrame) &&
		countLimitPushdownShortestPathHarnessCalls(sourceCTE.Query) == 1 {
		// Multiple harness calls in one source CTE would make one outer LIMIT
		// ambiguous, so only the single-harness case is rewritten.
		appendLimitToShortestPathHarness(&sourceCTE.Query, currentPart.Limit)
		return true
	}

	return false
}

// findCTE returns the named top-level common table expression, if present.
func findCTE(query *pgsql.Query, cteName pgsql.Identifier) *pgsql.CommonTableExpression {
	if query.CommonTableExpressions == nil {
		return nil
	}

	for idx := range query.CommonTableExpressions.Expressions {
		nextCTE := &query.CommonTableExpressions.Expressions[idx]

		if nextCTE.Alias.Name == cteName {
			return nextCTE
		}
	}

	return nil
}

// applyLimitToCTE assigns a limit to the named common table expression.
func applyLimitToCTE(query *pgsql.Query, cteName pgsql.Identifier, limit pgsql.Expression) bool {
	if cte := findCTE(query, cteName); cte != nil {
		cte.Query.Limit = limit
		return true
	}

	return false
}

// pushDownTraversalLimit moves an outer limit to a semantically transparent traversal CTE.
func pushDownTraversalLimit(currentPart *QueryPart, tailSelect pgsql.Select) bool {
	sourceFrame, canPushDown := limitPushdownTailSource(currentPart, tailSelect)
	if !canPushDown || !currentPart.CanPushDownLimitTo(sourceFrame) {
		return false
	}

	return applyLimitToCTE(currentPart.Model, sourceFrame, currentPart.Limit)
}

// projectionAliasBindings maps internal binding identifiers to their visible projection aliases.
func projectionAliasBindings(scope *Scope, projections []*Projection) map[pgsql.Identifier]pgsql.Identifier {
	aliases := map[pgsql.Identifier]pgsql.Identifier{}

	for _, projection := range projections {
		if !projection.Alias.Set {
			continue
		}

		if binding, bound := scope.AliasedLookup(projection.Alias.Value); bound {
			aliases[binding.Identifier] = projection.Alias.Value
		}
	}

	return aliases
}

// resolveTailOrderBy expands projection aliases inside expressions. PostgreSQL
// only accepts an output-column alias as a whole sort item; nested references
// must use the expression that computes that output.
func (s *Translator) resolveTailOrderBy(part *QueryPart, projection pgsql.Projection) error {
	visibleAliases := projectionAliasBindings(s.scope, part.projections.Items)
	expressions := projectionAliasExpressions(projection)
	aliases := map[pgsql.Identifier]pgsql.Expression{}
	for binding, alias := range visibleAliases {
		aliases[binding] = pgsql.NewParenthetical(expressions[alias])
	}
	// Key substitutions by binding identity so user aliases cannot capture input
	// bindings whose generated names happen to have the same spelling.
	for _, item := range part.SortItems {
		if identifier, bare := item.Expression.(pgsql.Identifier); bare {
			if binding, found := s.scope.Lookup(identifier); found && binding.LastProjection != nil {
				if err := RewriteFrameBindings(s.scope, item); err != nil {
					return err
				}
				continue
			}
			if alias, projected := visibleAliases[identifier]; projected && !part.projections.Distinct {
				item.Expression = alias
				continue
			}
		}
		item.Expression = rewriteCurrentFrameProjectionReferences(item.Expression, "", aliases)
		if err := RewriteFrameBindings(s.scope, item); err != nil {
			return err
		}
		// A leading UNWIND exposes a bare column. Qualify it to stop SQL's
		// output-alias precedence from changing ORDER BY's input identity.
		if identifier, bare := unwrapParenthetical(item.Expression).(pgsql.Identifier); bare {
			if binding, found := s.scope.Lookup(identifier); found && binding.LastProjection == nil {
				item.Expression = pgsql.CompoundIdentifier{identifier, identifier}
			}
		}
	}
	return nil
}

// distinctTailOrderBy sorts projected values outside DISTINCT, where SQL permits
// expressions over output aliases. The inner query carries the computed keys.
func (s *Translator) distinctTailOrderBy(part *QueryPart, projection pgsql.Select) error {
	binding, err := s.scope.DefineNew(pgsql.Scope)
	if err != nil {
		return err
	}
	output := pgsql.Projection{}
	for _, item := range part.projections.Items {
		reference := pgsql.CompoundIdentifier{binding.Identifier, item.Alias.Value}
		output = append(output, &pgsql.AliasedExpression{Expression: reference, Alias: item.Alias})
	}
	if err := s.resolveTailOrderBy(part, projection.Projection); err != nil {
		return err
	}
	projection.Projection = append(pgsql.Projection(nil), projection.Projection...)
	for _, item := range part.SortItems {
		key, err := s.scope.DefineNew(pgsql.UnknownDataType)
		if err != nil {
			return err
		}
		for _, collision := projectionAliasExpressions(projection.Projection)[key.Identifier]; collision; {
			key, err = s.scope.DefineNew(pgsql.UnknownDataType)
			if err != nil {
				return err
			}
			_, collision = projectionAliasExpressions(projection.Projection)[key.Identifier]
		}
		// Valid DISTINCT sort keys depend only on the projected values.
		// Carrying those keys through DISTINCT preserves the distinct rows.
		projection.Projection = append(projection.Projection, &pgsql.AliasedExpression{
			Expression: item.Expression, Alias: pgsql.AsOptionalIdentifier(key.Identifier),
		})
		item.Expression = pgsql.CompoundIdentifier{binding.Identifier, key.Identifier}
	}
	part.Model.Body = pgsql.Select{
		Projection: output,
		From: []pgsql.FromClause{{Source: pgsql.AliasedExpression{
			Expression: pgsql.NewParenthetical(pgsql.Query{Body: projection}),
			Alias:      pgsql.AsOptionalIdentifier(binding.Identifier),
		}}},
	}
	return nil
}

// pathCompositeReferenceCount records how a path and each of its component arrays are reused by a projection stage.
type pathCompositeReferenceCount struct {
	// binding is the unmaterialized path binding being counted.
	binding *BoundIdentifier

	// full counts references to the complete path value.
	full int

	// nodes counts references to the path's node array.
	nodes int

	// edges counts references to the path's edge array.
	edges int
}

// componentReferences returns the combined number of node-array and edge-array references.
func (s pathCompositeReferenceCount) componentReferences() int {
	return s.nodes + s.edges
}

// totalReferences returns the number of complete-path and component-array references.
func (s pathCompositeReferenceCount) totalReferences() int {
	return s.full + s.componentReferences()
}

// pathCompositeBinding resolves an identifier to an unmaterialized path-composite binding.
func pathCompositeBinding(scope *Scope, identifier pgsql.Identifier) (*BoundIdentifier, bool) {
	binding, bound := scope.Lookup(identifier)
	if !bound {
		binding, bound = scope.AliasedLookup(identifier)
	}

	if !bound || binding.DataType != pgsql.PathComposite || binding.LastProjection != nil {
		return nil, false
	}

	return binding, true
}

// ensurePathCompositeReferenceCount returns the stable counter for a binding and records first-seen order.
func ensurePathCompositeReferenceCount(
	counts map[pgsql.Identifier]*pathCompositeReferenceCount,
	orderedCounts *[]*pathCompositeReferenceCount,
	binding *BoundIdentifier,
) *pathCompositeReferenceCount {
	if count, seen := counts[binding.Identifier]; seen {
		return count
	}

	count := &pathCompositeReferenceCount{
		binding: binding,
	}

	counts[binding.Identifier] = count
	*orderedCounts = append(*orderedCounts, count)

	return count
}

// countPathCompositeComponents counts references to node and edge arrays of unmaterialized path composites.
func countPathCompositeComponents(scope *Scope, expressions ...pgsql.Expression) ([]*pathCompositeReferenceCount, error) {
	var (
		counts        = map[pgsql.Identifier]*pathCompositeReferenceCount{}
		orderedCounts []*pathCompositeReferenceCount
	)

	for _, expression := range expressions {
		if expression == nil {
			continue
		}

		if err := walk.PgSQL(expression, walk.NewSimpleVisitor[pgsql.SyntaxNode](func(node pgsql.SyntaxNode, _ walk.VisitorHandler) {
			reference, isRowColumnReference := node.(pgsql.RowColumnReference)
			if !isRowColumnReference || (reference.Column != pgsql.ColumnNodes && reference.Column != pgsql.ColumnEdges) {
				return
			}

			identifier, isIdentifier := unwrapParenthetical(reference.Identifier).(pgsql.Identifier)
			if !isIdentifier {
				return
			}

			binding, bound := pathCompositeBinding(scope, identifier)
			if !bound {
				return
			}

			count := ensurePathCompositeReferenceCount(counts, &orderedCounts, binding)
			switch reference.Column {
			case pgsql.ColumnNodes:
				count.nodes += 1
			case pgsql.ColumnEdges:
				count.edges += 1
			}
		})); err != nil {
			return nil, err
		}
	}

	return orderedCounts, nil
}

// countPathCompositeProjectionReferences counts complete and component references made by projection items.
func countPathCompositeProjectionReferences(scope *Scope, projections []*Projection) ([]*pathCompositeReferenceCount, error) {
	var (
		counts        = map[pgsql.Identifier]*pathCompositeReferenceCount{}
		orderedCounts []*pathCompositeReferenceCount
		expressions   = make([]pgsql.Expression, 0, len(projections))
	)

	for _, projection := range projections {
		expressions = append(expressions, projection.SelectItem)

		identifier, isIdentifier := projection.SelectItem.(pgsql.Identifier)
		if !isIdentifier {
			continue
		}

		binding, bound := pathCompositeBinding(scope, identifier)
		if !bound {
			continue
		}

		ensurePathCompositeReferenceCount(counts, &orderedCounts, binding).full += 1
	}

	componentCounts, err := countPathCompositeComponents(scope, expressions...)
	if err != nil {
		return nil, err
	}

	for _, componentCount := range componentCounts {
		count := ensurePathCompositeReferenceCount(counts, &orderedCounts, componentCount.binding)
		count.nodes += componentCount.nodes
		count.edges += componentCount.edges
	}

	return orderedCounts, nil
}

// tailPathCompositeStageBindings selects paths whose node arrays must be staged for a tail constraint.
func tailPathCompositeStageBindings(scope *Scope, expression pgsql.Expression) ([]*BoundIdentifier, error) {
	counts, err := countPathCompositeComponents(scope, expression)
	if err != nil {
		return nil, err
	}

	bindings := make([]*BoundIdentifier, 0, len(counts))
	for _, count := range counts {
		if count.nodes > 0 {
			bindings = append(bindings, count.binding)
		}
	}

	return bindings, nil
}

// projectionPathCompositeStageBindings selects paths reused enough to warrant one intermediate materialization.
func projectionPathCompositeStageBindings(scope *Scope, projections []*Projection) ([]*BoundIdentifier, error) {
	counts, err := countPathCompositeProjectionReferences(scope, projections)
	if err != nil {
		return nil, err
	}

	bindings := make([]*BoundIdentifier, 0, len(counts))
	for _, count := range counts {
		switch {
		case count.full > 0 && count.totalReferences() > count.full:
			bindings = append(bindings, count.binding)
		case count.full > 1:
			bindings = append(bindings, count.binding)
		case count.nodes > 0 && count.componentReferences() > 1:
			bindings = append(bindings, count.binding)
		}
	}

	return bindings, nil
}

// mergePathCompositeStageBindings combines binding lists in first-seen order without duplicates.
func mergePathCompositeStageBindings(bindingSets ...[]*BoundIdentifier) []*BoundIdentifier {
	var (
		merged = make([]*BoundIdentifier, 0)
		seen   = map[pgsql.Identifier]struct{}{}
	)

	for _, bindings := range bindingSets {
		for _, binding := range bindings {
			if _, alreadySeen := seen[binding.Identifier]; alreadySeen {
				continue
			}

			seen[binding.Identifier] = struct{}{}
			merged = append(merged, binding)
		}
	}

	return merged
}

// stagePathCompositeBindings adds lateral sources that materialize selected paths once for downstream reuse.
func (s *Translator) stagePathCompositeBindings(fromClauses []pgsql.FromClause, bindings []*BoundIdentifier) ([]pgsql.FromClause, error) {
	accumulatedFromClauses := fromClauses

	for _, binding := range bindings {
		stageBinding, err := s.scope.DefineNew(pgsql.Scope)
		if err != nil {
			return nil, err
		}

		stageFrame := &Frame{
			Binding:         stageBinding,
			Visible:         pgsql.AsIdentifierSet(binding.Identifier),
			Exported:        pgsql.AsIdentifierSet(binding.Identifier),
			stashedVisible:  pgsql.NewIdentifierSet(),
			stashedExported: pgsql.NewIdentifierSet(),
			Synthetic:       true,
		}

		stageProjection, err := buildProjection(binding.Identifier, binding, s.scope, binding.LastProjection)
		if err != nil {
			return nil, err
		}

		accumulatedFromClauses = append(accumulatedFromClauses, pgsql.FromClause{
			Source: pgsql.LateralSubquery{
				Query: pgsql.Query{
					Body: pgsql.Select{
						Projection: stageProjection,
					},
					Offset: pgsql.NewLiteral(0, pgsql.Int),
				},
				Binding: models.OptionalValue(stageBinding.Identifier),
			},
		})

		binding.MaterializedBy(stageFrame)
	}

	return accumulatedFromClauses, nil
}

// buildTailProjection renders the final select, stages reused paths, and applies grouping, ordering, skip, and limit.
func (s *Translator) buildTailProjection() error {
	var (
		currentPart           = s.query.CurrentPart()
		singlePartQuerySelect = pgsql.Select{
			Distinct: currentPart.projections.Distinct,
		}
	)

	singlePartQuerySelect.From = s.collectProjectionFromFrames(currentPart.projections.Items)
	singlePartQuerySelect.From = append(singlePartQuerySelect.From, unwindFromClauses(currentPart.ConsumeUnwindClauses())...)

	if projectionConstraint, err := s.treeTranslator.ConsumeAllConstraints(); err != nil {
		return err
	} else if constraintStagedBindings, err := tailPathCompositeStageBindings(s.scope, projectionConstraint.Expression); err != nil {
		return err
	} else if projectionStagedBindings, err := projectionPathCompositeStageBindings(s.scope, currentPart.projections.Items); err != nil {
		return err
	} else if stagedFromClauses, err := s.stagePathCompositeBindings(
		singlePartQuerySelect.From,
		mergePathCompositeStageBindings(constraintStagedBindings, projectionStagedBindings),
	); err != nil {
		return err
	} else if projection, err := buildExternalProjection(s.scope, currentPart.projections.Items); err != nil {
		return err
	} else if resolvedConstraint, err := resolvePathCompositeFieldReferences(s.scope, projectionConstraint.Expression); err != nil {
		return err
	} else if err := RewriteFrameBindings(s.scope, resolvedConstraint); err != nil {
		return err
	} else {
		singlePartQuerySelect.From = stagedFromClauses
		singlePartQuerySelect.Projection = projection
		singlePartQuerySelect.Where = resolvedConstraint

		// Apply GROUP BY logic after projections are built and frame bindings are rewritten
		if currentPart.HasProjections() {
			var (
				hasAggregates     = false
				nonAggregateExprs = []pgsql.Expression{}
			)

			// Check if any projections contain aggregate functions
			for _, projectionItem := range currentPart.projections.Items {
				if aggregatedFunctionSymbols, err := GetAggregatedFunctionParameterSymbolsIn(projectionItem.SelectItem); err != nil {
					return err
				} else if !aggregatedFunctionSymbols.IsEmpty() {
					hasAggregates = true
					continue
				}
			}

			// If aggregates are present, collect non-aggregate expressions for GROUP BY
			if hasAggregates {
				for _, projectionItem := range projection {
					if groupByExpressions, err := NonAggregateGroupByExpressions(projectionItem); err != nil {
						return err
					} else {
						nonAggregateExprs = append(nonAggregateExprs, groupByExpressions...)
					}
				}

				// Add non-aggregate expressions to GROUP BY
				singlePartQuerySelect.GroupBy = nonAggregateExprs
			}
		}
	}

	currentPart.Model.Body = singlePartQuerySelect
	if pushDownShortestPathLimit(currentPart, singlePartQuerySelect) ||
		pushDownTraversalLimit(currentPart, singlePartQuerySelect) {
		s.recordLowering(optimize.LoweringLimitPushdown)
	}

	if currentPart.Skip != nil {
		currentPart.Model.Offset = currentPart.Skip
	}

	if currentPart.Limit != nil {
		currentPart.Model.Limit = currentPart.Limit
	}

	if len(currentPart.SortItems) > 0 {
		if singlePartQuerySelect.Distinct {
			if err := s.distinctTailOrderBy(currentPart, singlePartQuerySelect); err != nil {
				return err
			}
		} else if err := s.resolveTailOrderBy(currentPart, singlePartQuerySelect.Projection); err != nil {
			return err
		}

		currentPart.Model.OrderBy = currentPart.SortItems
	}

	return nil
}

// ensureProjectionAliasBinding gives a new expression its own typed binding. A
// materialized alias still describes the input value and must not be reused for
// a conversion that changes the output type.
func (s *Translator) ensureProjectionAliasBinding(alias pgsql.Identifier, selectItem pgsql.SelectItem) error {
	if binding, isBound := s.scope.AliasedLookup(alias); isBound {
		if _, isIdentifier := unwrapParenthetical(selectItem).(pgsql.Identifier); isIdentifier || binding.LastProjection == nil {
			return nil
		}
	}

	inferredType, err := s.inferExpressionType(selectItem)
	if err != nil {
		return err
	}
	if isPropertyLookup(unwrapParenthetical(selectItem)) {
		// Projected properties use -> and retain a JSONB value across WITH.
		inferredType = pgsql.JSONB
	}

	newBinding, err := s.scope.DefineNew(inferredType)
	if err != nil {
		return err
	}

	s.scope.Alias(alias, newBinding)
	return nil
}

// ensureSortItemProjectionAliases registers visible aliases that ORDER BY items may reference.
func (s *Translator) ensureSortItemProjectionAliases() error {
	currentPart := s.query.CurrentPart()
	if currentPart.projections == nil {
		return nil
	}

	for _, projection := range currentPart.projections.Items {
		if !projection.Alias.Set {
			continue
		}

		if _, isIdentifier := unwrapParenthetical(projection.SelectItem).(pgsql.Identifier); !isIdentifier {
			continue
		}

		if err := s.ensureProjectionAliasBinding(projection.Alias.Value, projection.SelectItem); err != nil {
			return err
		}
	}

	return nil
}

// isGreedyProjectionItem reports whether a Cypher projection item is the wildcard expression.
func isGreedyProjectionItem(projectionItem *cypher.ProjectionItem) bool {
	variable, isVariable := projectionItem.Expression.(*cypher.Variable)
	return isVariable && variable.Symbol == cypher.TokenLiteralAsterisk
}

// translateGreedyProjection replaces a wildcard placeholder with every named binding visible in the frame.
func (s *Translator) translateGreedyProjection(scope *Scope) error {
	currentPart := s.query.CurrentPart()
	if _, err := s.treeTranslator.PopOperand(); err != nil {
		return err
	}
	if currentPart.projections == nil || len(currentPart.projections.Items) == 0 {
		return fmt.Errorf("greedy projection has no prepared projection item")
	}

	// Entering the projection item reserves one slot. Replace that placeholder
	// with a projection for every named binding visible at this boundary.
	currentPart.projections.Items = currentPart.projections.Items[:len(currentPart.projections.Items)-1]
	projected := 0
	for _, identifier := range scope.CurrentFrame().Known().Slice() {
		binding, found := scope.Lookup(identifier)
		if !found {
			return fmt.Errorf("unable to resolve greedy projection binding %s", identifier)
		}
		for _, symbol := range scope.Symbols(binding) {
			currentPart.projections.Items = append(currentPart.projections.Items, &Projection{
				SelectItem: binding.Identifier,
				Alias:      models.OptionalValue(symbol),
			})
			projected++
		}
	}

	if projected == 0 {
		return fmt.Errorf("greedy projection requires at least one named binding")
	}
	currentPart.projections.Frame = scope.CurrentFrame()
	return nil
}

// translateProjectionItem records one translated select expression and establishes its explicit or implicit alias.
func (s *Translator) translateProjectionItem(scope *Scope, projectionItem *cypher.ProjectionItem) error {
	if isGreedyProjectionItem(projectionItem) {
		return s.translateGreedyProjection(scope)
	}

	if alias, hasAlias, err := extractIdentifierFromCypherExpression(projectionItem); err != nil {
		return err
	} else if nextExpression, err := s.treeTranslator.PopOperand(); err != nil {
		return err
	} else if selectItem, isProjection := concreteEmptyArray(nextExpression).(pgsql.SelectItem); !isProjection {
		s.SetErrorf("invalid type for select item: %T", nextExpression)
	} else {
		if identifiers, err := ExtractSyntaxNodeReferences(selectItem); err != nil {
			return err
		} else if identifiers.Len() > 0 {
			// Identifier lookups will require a scope reference
			s.query.CurrentPart().projections.Frame = s.scope.CurrentFrame()
		}

		if !hasAlias {
			var buffer bytes.Buffer
			if err := cypherFormat.NewCypherEmitter(false).WriteExpression(&buffer, projectionItem.Expression); err != nil {
				return fmt.Errorf("format implicit projection name: %w", err)
			}
			alias = pgsql.Identifier(buffer.String())
			hasAlias = true
		}

		switch typedSelectItem := unwrapParenthetical(selectItem).(type) {
		case pgsql.Identifier:
			// If this is an identifier then assume the identifier as the projection alias since the translator
			// rewrites all identifiers
			if !hasAlias {
				if boundSelectItem, bound := scope.Lookup(typedSelectItem); !bound {
					return fmt.Errorf("invalid identifier: %s", typedSelectItem)
				} else {
					s.query.CurrentPart().CurrentProjection().SetAlias(boundSelectItem.Aliased())
				}
			}

		case *pgsql.BinaryExpression:
			// Binary expressions are used when properties are returned from a result projection
			// e.g. match (n) return n.prop
			if propertyLookup, isPropertyLookup := expressionToPropertyLookupBinaryExpression(typedSelectItem); isPropertyLookup {
				// Ensure that projections maintain the raw JSONB type of the field
				propertyLookup.Operator = pgsql.OperatorJSONField
			}

			if hasAlias {
				if err := s.ensureProjectionAliasBinding(alias, selectItem); err != nil {
					return err
				}
			}

		default:
			if hasAlias {
				if err := s.ensureProjectionAliasBinding(alias, selectItem); err != nil {
					return err
				}
			}
		}

		if hasAlias {
			if s.collectIDEntityType.IsKnown() {
				if binding, found := scope.AliasedLookup(alias); found {
					binding.collectedEntityType = s.collectIDEntityType
				}
			}
			s.query.CurrentPart().CurrentProjection().SetAlias(alias)
		}

		s.query.CurrentPart().CurrentProjection().SelectItem = selectItem
	}

	return nil
}

// prepareProjection initializes a query part's projection state and validates literal SKIP and LIMIT values.
func (s *Translator) prepareProjection(projection *cypher.Projection) error {
	currentPart := s.query.CurrentPart()
	currentPart.PrepareProjections(projection.Distinct)

	if projection.Skip != nil {
		if parameter, ok := projection.Skip.Value.(*cypher.Parameter); ok {
			if value, err := s.translatePageParameter(parameter); err != nil {
				return err
			} else {
				currentPart.Skip = value
			}
		} else if cypherLiteral, isLiteral := projection.Skip.Value.(*cypher.Literal); !isLiteral {
			return fmt.Errorf("expected an integer literal or parameter skip value but received: %T", projection.Skip.Value)
		} else if pgLiteral, err := pgsql.AsLiteral(cypherLiteral.Value); err != nil {
			return err
		} else {
			currentPart.Skip = pgLiteral
		}
	}

	if projection.Limit != nil {
		if parameter, ok := projection.Limit.Value.(*cypher.Parameter); ok {
			if value, err := s.translatePageParameter(parameter); err != nil {
				return err
			} else {
				currentPart.Limit = value
			}
		} else if cypherLiteral, isLiteral := projection.Limit.Value.(*cypher.Literal); !isLiteral {
			return fmt.Errorf("expected an integer literal or parameter limit value but received: %T", projection.Limit.Value)
		} else if pgLiteral, err := pgsql.AsLiteral(cypherLiteral.Value); err != nil {
			return err
		} else {
			currentPart.Limit = pgLiteral
		}
	}

	return nil
}

// translatePageParameter uses the ordinary parameter binder because the
// translation walker intentionally treats SKIP and LIMIT values as leaves.
func (s *Translator) translatePageParameter(parameter *cypher.Parameter) (pgsql.Expression, error) {
	if err := s.validatePageParameter(parameter); err != nil {
		return nil, err
	}
	s.Enter(parameter)
	if err := s.Error(); err != nil {
		return nil, err
	}
	return s.treeTranslator.PopOperand()
}

// validatePageParameter prevents PostgreSQL casts from rounding fractional
// pages or treating NULL as an unlimited page. Parameters remain bound in SQL
// so cached translations can rebind their values.
func (s *Translator) validatePageParameter(parameter *cypher.Parameter) error {
	switch value := s.resolveParameterValue(parameter).(type) {
	case int:
		if value >= 0 {
			return nil
		}
	case int32:
		if value >= 0 {
			return nil
		}
	case int64:
		if value >= 0 {
			return nil
		}
	}
	return fmt.Errorf("paging parameter %q must be a non-negative integer", parameter.Symbol)
}
