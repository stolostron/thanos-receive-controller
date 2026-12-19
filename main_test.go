package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/thanos-io/thanos/pkg/receive"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

const (
	pollInterval = 100 * time.Millisecond
	pollTimeout  = 5 * time.Second
)

func intPointer(i int32) *int32 {
	return &i
}

// nolint:funlen, maintidx
func TestController(t *testing.T) {
	ctx := context.Background()
	port := 10901

	for _, tt := range []struct {
		name          string
		hashrings     []receive.HashringConfig
		statefulsets  []*appsv1.StatefulSet
		clusterDomain string
		expected      []receive.HashringConfig
	}{
		{
			name:     "Empty",
			expected: nil,
		},
		{
			name: "OneHashringNoStatefulSet",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
			}},
			clusterDomain: "cluster.local",
			expected:      []receive.HashringConfig{{Hashring: "hashring0"}},
		},
		{
			name: "OneHashringOneStatefulSetNoMatch",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:   "hashring0",
						Labels: map[string]string{"a": "b"},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
		},
		{
			name: "OneHashringOneStatefulSet",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "thanos-receive-hashring0",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
				Endpoints: []receive.Endpoint{
					{Address: "thanos-receive-hashring0-0.h0.namespace.svc.cluster.local:10901"},
					{Address: "thanos-receive-hashring0-1.h0.namespace.svc.cluster.local:10901"},
					{Address: "thanos-receive-hashring0-2.h0.namespace.svc.cluster.local:10901"},
				},
			}},
		},
		{
			name: "OneHashringOneStatefulSetOneBadStatefulSet",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring0",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring123",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring123",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(123),
						ServiceName: "h123",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
				Endpoints: []receive.Endpoint{
					{Address: "hashring0-0.h0.namespace.svc.cluster.local:10901"},
					{Address: "hashring0-1.h0.namespace.svc.cluster.local:10901"},
					{Address: "hashring0-2.h0.namespace.svc.cluster.local:10901"},
				},
			}},
		},
		{
			name: "OneHashringManyStatefulSets",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}, {
				Hashring: "hashring1",
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring0",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring1",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring1",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(2),
						ServiceName: "h1",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
				Endpoints: []receive.Endpoint{
					{Address: "hashring0-0.h0.namespace.svc.cluster.local:10901"},
					{Address: "hashring0-1.h0.namespace.svc.cluster.local:10901"},
					{Address: "hashring0-2.h0.namespace.svc.cluster.local:10901"},
				},
			}, {
				Hashring: "hashring1",
				Endpoints: []receive.Endpoint{
					{Address: "hashring1-0.h1.namespace.svc.cluster.local:10901"},
					{Address: "hashring1-1.h1.namespace.svc.cluster.local:10901"},
				},
			}},
		},
		{
			name: "OneHashringLabelKeyManyStatefulSets",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring0",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring1",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(2),
						ServiceName: "h0",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{
				{
					Hashring: "hashring0",
					Tenants:  []string{"foo", "bar"},
					Endpoints: []receive.Endpoint{
						{Address: "hashring0-0.h0.namespace.svc.cluster.local:10901"},
						{Address: "hashring0-1.h0.namespace.svc.cluster.local:10901"},
						{Address: "hashring0-2.h0.namespace.svc.cluster.local:10901"},
						{Address: "hashring1-0.h0.namespace.svc.cluster.local:10901"},
						{Address: "hashring1-1.h0.namespace.svc.cluster.local:10901"},
					},
				},
			},
		},
		{
			clusterDomain: "",
			name:          "OneHashringOneStatefulSetNoClusterDomain",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring1",
				Tenants:  []string{"fooo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "thanos-receive-hashring1",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring1",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
			},
			expected: []receive.HashringConfig{{
				Hashring: "hashring1",
				Tenants:  []string{"fooo", "bar"},
				Endpoints: []receive.Endpoint{
					{Address: "thanos-receive-hashring1-0.h0.namespace.svc:10901"},
					{Address: "thanos-receive-hashring1-1.h0.namespace.svc:10901"},
					{Address: "thanos-receive-hashring1-2.h0.namespace.svc:10901"},
				},
			}},
		},
	} {
		name := tt.name
		hashrings := tt.hashrings
		statefulsets := tt.statefulsets
		expected := tt.expected
		clusterDomain := tt.clusterDomain

		t.Run(name, func(t *testing.T) {
			opts := &options{
				labelKey:               "a",
				labelValue:             "b",
				fileName:               "hashrings.json",
				clusterDomain:          clusterDomain,
				configMapName:          "original",
				configMapGeneratedName: "generated",
				namespace:              "namespace",
				port:                   port,
				scheme:                 "http",
			}
			klient := fake.NewSimpleClientset()
			cleanUp := setupController(ctx, t, klient, opts)
			defer cleanUp()

			_ = createInitialResources(ctx, t, klient, opts, hashrings, statefulsets)

			buf, err := json.Marshal(expected)
			if err != nil {
				t.Fatalf("got unexpected error marshaling expected hashrings: %v", err)
			}

			// Poll until the ConfigMap data matches the expected value.
			waitForConfigMapData(t, ctx, klient, opts.namespace, opts.configMapGeneratedName, opts.fileName, string(buf), name)
		})
	}
}

func TestControllerConfigmapUpdate(t *testing.T) {
	ctx := context.Background()
	port := 10901
	originalHashrings := []receive.HashringConfig{{
		Hashring: "hashring0",
		Tenants:  []string{"foo", "bar"},
		Endpoints: []receive.Endpoint{
			{Address: "thanos-receive-hashring0-0.h0.namespace.svc.cluster.local:10901"},
			{Address: "thanos-receive-hashring0-1.h0.namespace.svc.cluster.local:10901"},
			{Address: "thanos-receive-hashring0-2.h0.namespace.svc.cluster.local:10901"},
		},
	}}
	intendedLabels := map[string]string{
		"manual": "change",
	}

	for _, tt := range []struct {
		name            string
		hashrings       []receive.HashringConfig
		labels          map[string]string
		shouldBeUpdated bool
	}{
		{
			name: "DifferentHashring",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar", "baz"},
			}},
			labels:          intendedLabels,
			shouldBeUpdated: true,
		},
		{
			name:            "KeepLabels",
			hashrings:       originalHashrings,
			labels:          intendedLabels,
			shouldBeUpdated: false,
		},
	} {
		name := tt.name
		hashrings := tt.hashrings
		labels := tt.labels
		shouldBeUpdated := tt.shouldBeUpdated

		t.Run(name, func(t *testing.T) {
			opts := &options{
				labelKey:               "a",
				labelValue:             "b",
				fileName:               "hashrings.json",
				clusterDomain:          "cluster.local",
				configMapName:          "original",
				configMapGeneratedName: "generated",
				namespace:              "namespace",
				port:                   port,
				scheme:                 "http",
			}
			klient := fake.NewSimpleClientset()

			cm := createInitialResources(ctx, t, klient, opts,
				originalHashrings,
				[]*appsv1.StatefulSet{
					{
						ObjectMeta: metav1.ObjectMeta{
							Name: "thanos-receive-hashring0",
							Labels: map[string]string{
								"a":              "b",
								hashringLabelKey: "hashring0",
							},
						},
						Spec: appsv1.StatefulSetSpec{
							Replicas:    intPointer(3),
							ServiceName: "h0",
						},
					},
				})

			buf, err := json.Marshal(hashrings)
			if err != nil {
				t.Fatalf("got unexpected error marshaling hashrings: %v", err)
			}
			gcm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      opts.configMapGeneratedName,
					Namespace: opts.namespace,
					Labels:    labels,
				},
				Data: map[string]string{
					opts.fileName: string(buf),
				},
			}
			if _, err = klient.CoreV1().ConfigMaps(opts.namespace).Create(ctx, gcm, metav1.CreateOptions{}); err != nil {
				t.Fatalf("got unexpected error creating ConfigMap: %v", err)
			}

			cleanUp := setupController(ctx, t, klient, opts)
			defer cleanUp()

			// Poll until the ConfigMap data matches the expected reconciled state.
			expectedBuf, expectedErr := json.Marshal(originalHashrings)
			if expectedErr != nil {
				t.Fatalf("got unexpected error marshaling expected hashrings: %v", expectedErr)
			}
			gcm = waitForConfigMapData(t, ctx, klient, opts.namespace, opts.configMapGeneratedName, opts.fileName, string(expectedBuf), name)

			if shouldBeUpdated {
				// Generated configmap should be overfidden by default properties.
				if cmp.Equal(gcm.Labels, map[string]string{}) {
					t.Errorf("generated configmap should have been updated\ncase:\t%q\noriginal:\t%+v\ngenerated:\t%+v\n", name, cm.Labels, gcm.Labels)
				}
			} else {
				// Generated configmap should preserve changes.
				if !cmp.Equal(gcm.Labels, labels) {
					t.Errorf("generated configmap should NOT have been updated\ncase:\t%q\noriginal:\t%+v\ngenerated:\t%+v\n", name, cm.Labels, gcm.Labels)
				}
			}
		})
	}
}

// nolint:funlen, maintidx
func TestControllerWithAzAware(t *testing.T) {
	ctx := context.Background()
	port := 10901

	for _, tt := range []struct {
		name          string
		hashrings     []receive.HashringConfig
		statefulsets  []*appsv1.StatefulSet
		clusterDomain string
		expected      []receive.HashringConfig
	}{
		{
			name:     "Empty",
			expected: nil,
		},
		{
			name: "OneHashringNoStatefulSet",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
			}},
			clusterDomain: "cluster.local",
			expected:      []receive.HashringConfig{{Hashring: "hashring0"}},
		},
		{
			name: "OneHashringOneStatefulSetNoMatch",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:   "hashring0",
						Labels: map[string]string{"a": "b"},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
		},
		{
			name: "OneHashringOneStatefulSet",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "thanos-receive-hashring0",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
				Endpoints: []receive.Endpoint{
					{
						Address: "thanos-receive-hashring0-0.h0.namespace.svc.cluster.local:10901",
						AZ:      "thanos-receive-hashring0",
					},
					{
						Address: "thanos-receive-hashring0-1.h0.namespace.svc.cluster.local:10901",
						AZ:      "thanos-receive-hashring0",
					},
					{
						Address: "thanos-receive-hashring0-2.h0.namespace.svc.cluster.local:10901",
						AZ:      "thanos-receive-hashring0",
					},
				},
			}},
		},
		{
			name: "OneHashringOneStatefulSetOneBadStatefulSet",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring0",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring123",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring123",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(123),
						ServiceName: "h123",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
				Endpoints: []receive.Endpoint{
					{
						Address: "hashring0-0.h0.namespace.svc.cluster.local:10901",
						AZ:      "hashring0",
					},
					{
						Address: "hashring0-1.h0.namespace.svc.cluster.local:10901",
						AZ:      "hashring0",
					},
					{
						Address: "hashring0-2.h0.namespace.svc.cluster.local:10901",
						AZ:      "hashring0",
					},
				},
			}},
		},
		{
			name: "OneHashringManyStatefulSets",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}, {
				Hashring: "hashring1",
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring0",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring1",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring1",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(2),
						ServiceName: "h1",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
				Endpoints: []receive.Endpoint{
					{
						Address: "hashring0-0.h0.namespace.svc.cluster.local:10901",
						AZ:      "hashring0",
					},
					{
						Address: "hashring0-1.h0.namespace.svc.cluster.local:10901",
						AZ:      "hashring0",
					},
					{
						Address: "hashring0-2.h0.namespace.svc.cluster.local:10901",
						AZ:      "hashring0",
					},
				},
			}, {
				Hashring: "hashring1",
				Endpoints: []receive.Endpoint{
					{
						Address: "hashring1-0.h1.namespace.svc.cluster.local:10901",
						AZ:      "hashring1",
					},
					{
						Address: "hashring1-1.h1.namespace.svc.cluster.local:10901",
						AZ:      "hashring1",
					},
				},
			}},
		},
		{
			name: "OneHashringLabelKeyManyStatefulSets",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring0",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hashring1",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring0",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(2),
						ServiceName: "h0",
					},
				},
			},
			clusterDomain: "cluster.local",
			expected: []receive.HashringConfig{
				{
					Hashring: "hashring0",
					Tenants:  []string{"foo", "bar"},
					Endpoints: []receive.Endpoint{
						{
							Address: "hashring0-0.h0.namespace.svc.cluster.local:10901",
							AZ:      "hashring0",
						},
						{
							Address: "hashring0-1.h0.namespace.svc.cluster.local:10901",
							AZ:      "hashring0",
						},
						{
							Address: "hashring0-2.h0.namespace.svc.cluster.local:10901",
							AZ:      "hashring0",
						},
						{
							Address: "hashring1-0.h0.namespace.svc.cluster.local:10901",
							AZ:      "hashring1",
						},
						{
							Address: "hashring1-1.h0.namespace.svc.cluster.local:10901",
							AZ:      "hashring1",
						},
					},
				},
			},
		},
		{
			clusterDomain: "",
			name:          "OneHashringOneStatefulSetNoClusterDomain",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring1",
				Tenants:  []string{"fooo", "bar"},
			}},
			statefulsets: []*appsv1.StatefulSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "thanos-receive-hashring1",
						Labels: map[string]string{
							"a":              "b",
							hashringLabelKey: "hashring1",
						},
					},
					Spec: appsv1.StatefulSetSpec{
						Replicas:    intPointer(3),
						ServiceName: "h0",
					},
				},
			},
			expected: []receive.HashringConfig{{
				Hashring: "hashring1",
				Tenants:  []string{"fooo", "bar"},
				Endpoints: []receive.Endpoint{
					{
						Address: "thanos-receive-hashring1-0.h0.namespace.svc:10901",
						AZ:      "thanos-receive-hashring1",
					},
					{
						Address: "thanos-receive-hashring1-1.h0.namespace.svc:10901",
						AZ:      "thanos-receive-hashring1",
					},
					{
						Address: "thanos-receive-hashring1-2.h0.namespace.svc:10901",
						AZ:      "thanos-receive-hashring1",
					},
				},
			}},
		},
	} {
		name := tt.name
		hashrings := tt.hashrings
		statefulsets := tt.statefulsets
		expected := tt.expected
		clusterDomain := tt.clusterDomain

		t.Run(name, func(t *testing.T) {
			opts := &options{
				labelKey:               "a",
				labelValue:             "b",
				fileName:               "hashrings.json",
				clusterDomain:          clusterDomain,
				configMapName:          "original",
				configMapGeneratedName: "generated",
				namespace:              "namespace",
				port:                   port,
				scheme:                 "http",
				useAzAwareHashRing:     true,
			}
			klient := fake.NewSimpleClientset()
			cleanUp := setupController(ctx, t, klient, opts)
			defer cleanUp()

			_ = createInitialResources(ctx, t, klient, opts, hashrings, statefulsets)

			buf, err := json.Marshal(expected)
			if err != nil {
				t.Fatalf("got unexpected error marshaling expected hashrings: %v", err)
			}

			// Poll until the ConfigMap data matches the expected value.
			waitForConfigMapData(t, ctx, klient, opts.namespace, opts.configMapGeneratedName, opts.fileName, string(buf), name)
		})
	}
}

func TestControllerConfigmapUpdateWithAzAware(t *testing.T) {
	ctx := context.Background()
	port := 10901
	originalHashrings := []receive.HashringConfig{{
		Hashring: "hashring0",
		Tenants:  []string{"foo", "bar"},
		Endpoints: []receive.Endpoint{
			{
				Address: "thanos-receive-hashring0-0.h0.namespace.svc.cluster.local:10901",
				AZ:      "thanos-receive-hashring0",
			},
			{
				Address: "thanos-receive-hashring0-1.h0.namespace.svc.cluster.local:10901",
				AZ:      "thanos-receive-hashring0",
			},
			{
				Address: "thanos-receive-hashring0-2.h0.namespace.svc.cluster.local:10901",
				AZ:      "thanos-receive-hashring0",
			},
		},
	}}
	intendedLabels := map[string]string{
		"manual": "change",
	}

	for _, tt := range []struct {
		name            string
		hashrings       []receive.HashringConfig
		labels          map[string]string
		shouldBeUpdated bool
	}{
		{
			name: "DifferentHashring",
			hashrings: []receive.HashringConfig{{
				Hashring: "hashring0",
				Tenants:  []string{"foo", "bar", "baz"},
			}},
			labels:          intendedLabels,
			shouldBeUpdated: true,
		},
		{
			name:            "KeepLabels",
			hashrings:       originalHashrings,
			labels:          intendedLabels,
			shouldBeUpdated: false,
		},
	} {
		name := tt.name
		hashrings := tt.hashrings
		labels := tt.labels
		shouldBeUpdated := tt.shouldBeUpdated

		t.Run(name, func(t *testing.T) {
			opts := &options{
				labelKey:               "a",
				labelValue:             "b",
				fileName:               "hashrings.json",
				clusterDomain:          "cluster.local",
				configMapName:          "original",
				configMapGeneratedName: "generated",
				namespace:              "namespace",
				port:                   port,
				scheme:                 "http",
				useAzAwareHashRing:     true,
			}
			klient := fake.NewSimpleClientset()

			cm := createInitialResources(ctx, t, klient, opts,
				originalHashrings,
				[]*appsv1.StatefulSet{
					{
						ObjectMeta: metav1.ObjectMeta{
							Name: "thanos-receive-hashring0",
							Labels: map[string]string{
								"a":              "b",
								hashringLabelKey: "hashring0",
							},
						},
						Spec: appsv1.StatefulSetSpec{
							Replicas:    intPointer(3),
							ServiceName: "h0",
						},
					},
				})

			buf, err := json.Marshal(hashrings)
			if err != nil {
				t.Fatalf("got unexpected error marshaling hashrings: %v", err)
			}
			gcm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      opts.configMapGeneratedName,
					Namespace: opts.namespace,
					Labels:    labels,
				},
				Data: map[string]string{
					opts.fileName: string(buf),
				},
			}
			if _, err = klient.CoreV1().ConfigMaps(opts.namespace).Create(ctx, gcm, metav1.CreateOptions{}); err != nil {
				t.Fatalf("got unexpected error creating ConfigMap: %v", err)
			}

			cleanUp := setupController(ctx, t, klient, opts)
			defer cleanUp()

			// Poll until the ConfigMap data matches the expected reconciled state.
			expectedBuf, expectedErr := json.Marshal(originalHashrings)
			if expectedErr != nil {
				t.Fatalf("got unexpected error marshaling expected hashrings: %v", expectedErr)
			}
			gcm = waitForConfigMapData(t, ctx, klient, opts.namespace, opts.configMapGeneratedName, opts.fileName, string(expectedBuf), name)

			if shouldBeUpdated {
				// Generated configmap should be overfidden by default properties.
				if cmp.Equal(gcm.Labels, map[string]string{}) {
					t.Errorf("generated configmap should have been updated\ncase:\t%q\noriginal:\t%+v\ngenerated:\t%+v\n", name, cm.Labels, gcm.Labels)
				}
			} else {
				// Generated configmap should preserve changes.
				if !cmp.Equal(gcm.Labels, labels) {
					t.Errorf("generated configmap should NOT have been updated\ncase:\t%q\noriginal:\t%+v\ngenerated:\t%+v\n", name, cm.Labels, gcm.Labels)
				}
			}
		})
	}
}

// waitForConfigMapData polls until the ConfigMap's data for the given file matches the expected value,
// or fails the test after the timeout.
func waitForConfigMapData(t *testing.T, ctx context.Context, klient kubernetes.Interface,
	namespace, cmName, fileName, expected, testCase string) *corev1.ConfigMap {
	t.Helper()
	deadline := time.After(pollTimeout)
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	var lastCM *corev1.ConfigMap
	for {
		select {
		case <-deadline:
			var lastData string
			if lastCM != nil {
				lastData = lastCM.Data[fileName]
			}
			t.Fatalf("timed out waiting for ConfigMap data to match\ncase:\t%q\ngot:\t%s\nwant:\t%s",
				testCase, lastData, expected)
			return nil // unreachable, satisfies the compiler
		case <-ticker.C:
			cm, err := klient.CoreV1().ConfigMaps(namespace).Get(ctx, cmName, metav1.GetOptions{})
			if err != nil {
				continue
			}
			lastCM = cm
			if cm.Data[fileName] == expected {
				return cm
			}
		}
	}
}

func setupController(ctx context.Context, t *testing.T, klient kubernetes.Interface, opts *options) func() {
	t.Helper()

	c := newController(klient, nil, opts)
	stop := make(chan struct{})
	done := make(chan struct{})
	var runErr error

	//nolint:staticcheck
	go func() {
		defer close(done)
		runErr = c.run(ctx, stop)
	}()

	return func() {
		close(stop)
		<-done
		if runErr != nil {
			t.Errorf("got unexpected error: %v", runErr)
		}
	}
}

func createInitialResources(
	ctx context.Context,
	t *testing.T,
	klient kubernetes.Interface,
	opts *options,
	hashrings []receive.HashringConfig,
	statefulsets []*appsv1.StatefulSet,
) *corev1.ConfigMap {
	t.Helper()

	buf, err := json.Marshal(hashrings)
	if err != nil {
		t.Fatalf("got unexpected error marshaling initial hashrings: %v", err)
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      opts.configMapName,
			Namespace: opts.namespace,
		},
		Data: map[string]string{
			opts.fileName: string(buf),
		},
	}
	if _, err := klient.CoreV1().ConfigMaps(opts.namespace).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
		t.Fatalf("got unexpected error creating ConfigMap: %v", err)
	}

	for _, sts := range statefulsets {
		if _, err := klient.AppsV1().StatefulSets(opts.namespace).Create(ctx, sts, metav1.CreateOptions{}); err != nil {
			t.Fatalf("got unexpected error creating StatefulSet: %v", err)
		}
	}

	return cm
}
