/*
  Copyright 2026 The ARCORIS Authors

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

package _old

import (
	"math"
	"reflect"
	"testing"
)

// TestPoolPartitionRecommendation verifies score-to-recommendation projection.
func TestPoolPartitionRecommendation(t *testing.T) {
	tests := []struct {
		name   string
		scores PoolPartitionScores
		want   PoolPartitionRecommendationKind
	}{
		{name: "low signal", want: PoolPartitionRecommendationObserve},
		{
			name: "high risk",
			scores: PoolPartitionScores{
				Risk: PoolPartitionRiskScore{Value: 0.9},
			},
			want: PoolPartitionRecommendationInvestigateOwnership,
		},
		{
			name: "pressure waste",
			scores: PoolPartitionScores{
				Pressure: PoolPartitionPressureScore{Value: DefaultRecommendationHighPressureThreshold},
				Waste:    PoolPartitionWasteScore{Value: 0.7},
			},
			want: PoolPartitionRecommendationTrim,
		},
		{
			name: "waste",
			scores: PoolPartitionScores{
				Waste: PoolPartitionWasteScore{Value: 0.8},
			},
			want: PoolPartitionRecommendationShrinkRetention,
		},
		{
			name: "usefulness",
			scores: PoolPartitionScores{
				Usefulness: PoolPartitionUsefulnessScore{Value: 0.9},
				Pressure:   PoolPartitionPressureScore{Value: 0.1},
			},
			want: PoolPartitionRecommendationGrowRetention,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NewPoolPartitionRecommendation(tt.scores)
			if got.Kind != tt.want {
				t.Fatalf("NewPoolPartitionRecommendation() = %+v, want kind %d", got, tt.want)
			}
			if got.Confidence < 0 || got.Confidence > 1 {
				t.Fatalf("confidence out of range: %+v", got)
			}
		})
	}
}

func TestPoolPartitionRecommendationThresholdDefaults(t *testing.T) {
	thresholds := []struct {
		name  string
		value float64
	}{
		{name: "high_risk", value: DefaultRecommendationHighRiskThreshold},
		{name: "high_waste", value: DefaultRecommendationHighWasteThreshold},
		{name: "high_pressure", value: DefaultRecommendationHighPressureThreshold},
		{name: "high_usefulness", value: DefaultRecommendationHighUsefulnessThreshold},
		{name: "low_pressure", value: DefaultRecommendationLowPressureThreshold},
		{name: "minimum_action_confidence", value: DefaultRecommendationMinimumActionConfidence},
	}
	for _, threshold := range thresholds {
		if threshold.value <= 0 || threshold.value > 1 || math.IsNaN(threshold.value) || math.IsInf(threshold.value, 0) {
			t.Fatalf("default recommendation threshold %s = %v, want finite (0,1]", threshold.name, threshold.value)
		}
	}
	if recommendationPressureWasteConfidenceSignalCount != 2 {
		t.Fatalf("pressure/waste confidence signal count = %d, want structural pair count 2", recommendationPressureWasteConfidenceSignalCount)
	}
}

func TestPoolPartitionRecommendationDoesNotMutateScores(t *testing.T) {
	scores := PoolPartitionScores{
		Usefulness: PoolPartitionUsefulnessScore{
			Value: 0.9,
			Components: []PoolPartitionScoreComponent{
				{Name: "hit_ratio", Value: 1, Weight: 1},
			},
		},
		Pressure: PoolPartitionPressureScore{Value: 0.1},
	}
	original := scores
	original.Usefulness.Components = append([]PoolPartitionScoreComponent(nil), scores.Usefulness.Components...)

	recommendation := NewPoolPartitionRecommendation(scores)
	if !reflect.DeepEqual(scores, original) {
		t.Fatalf("scores mutated: got %+v, want %+v", scores, original)
	}
	if !reflect.DeepEqual(recommendation.Scores, original) {
		t.Fatalf("recommendation scores = %+v, want original %+v", recommendation.Scores, original)
	}
}

func TestPartitionRecommendationUsesUpdatedScoreSemantics(t *testing.T) {
	scores := PoolPartitionScores{
		Pressure: PoolPartitionPressureScore{Value: DefaultRecommendationHighPressureThreshold},
		Waste: PoolPartitionWasteScore{
			Value: 0.9,
			Components: []PoolPartitionScoreComponent{
				{Name: "retained_pressure", Value: 0.9, Weight: 1},
			},
		},
	}
	recommendation := NewPoolPartitionRecommendation(scores)
	if recommendation.Kind != PoolPartitionRecommendationTrim || recommendation.Reason != "pressure_waste" {
		t.Fatalf("recommendation = %+v, want pressure/waste trim advice", recommendation)
	}
	wantConfidence := (scores.Pressure.Value + scores.Waste.Value) / recommendationPressureWasteConfidenceSignalCount
	if recommendation.Confidence != wantConfidence {
		t.Fatalf("confidence = %v, want paired pressure/waste confidence %v", recommendation.Confidence, wantConfidence)
	}

	scores.Waste.Components[0].Name = "mutated"
	if recommendation.Scores.Waste.Components[0].Name == "mutated" {
		t.Fatalf("recommendation scores share mutable component storage with input")
	}
}
