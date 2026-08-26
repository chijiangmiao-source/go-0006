package domain

import "sort"

type LineageNode struct {
	Barcode       string        `json:"barcode"`
	BatchID       string        `json:"batch_id"`
	ParentBarcode string        `json:"parent_barcode,omitempty"`
	Purpose       SamplePurpose `json:"purpose"`
	AttemptNo     int           `json:"attempt_no"`
	Valid         bool          `json:"valid"`
}

type LineageEdge struct {
	ParentBarcode string `json:"parent_barcode"`
	ChildBarcode  string `json:"child_barcode"`
	Reason        string `json:"reason"`
}

type LineageGraph struct {
	BatchID string        `json:"batch_id"`
	Nodes   []LineageNode `json:"nodes"`
	Edges   []LineageEdge `json:"edges"`
}

func BuildLineage(batchID string, samples []Sample) LineageGraph {
	nodes := make([]LineageNode, 0, len(samples))
	edges := make([]LineageEdge, 0, len(samples))
	for _, sample := range samples {
		if sample.BatchID != batchID {
			continue
		}
		nodes = append(nodes, LineageNode{
			Barcode:       sample.Barcode,
			BatchID:       sample.BatchID,
			ParentBarcode: sample.ParentBarcode,
			Purpose:       sample.Purpose,
			AttemptNo:     sample.AttemptNo,
			Valid:         sample.Valid,
		})
		if sample.ParentBarcode != "" {
			edges = append(edges, LineageEdge{ParentBarcode: sample.ParentBarcode, ChildBarcode: sample.Barcode, Reason: string(sample.Purpose)})
		}
	}
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].AttemptNo != nodes[j].AttemptNo {
			return nodes[i].AttemptNo < nodes[j].AttemptNo
		}
		if nodes[i].ParentBarcode != nodes[j].ParentBarcode {
			return nodes[i].ParentBarcode < nodes[j].ParentBarcode
		}
		return nodes[i].Barcode < nodes[j].Barcode
	})
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].ParentBarcode != edges[j].ParentBarcode {
			return edges[i].ParentBarcode < edges[j].ParentBarcode
		}
		return edges[i].ChildBarcode < edges[j].ChildBarcode
	})
	return LineageGraph{BatchID: batchID, Nodes: nodes, Edges: edges}
}
