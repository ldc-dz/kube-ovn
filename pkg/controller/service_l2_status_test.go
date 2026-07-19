package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	metallbv1beta1 "go.universe.tf/metallb/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

func TestServiceL2StatusServiceKey(t *testing.T) {
	status := &metallbv1beta1.ServiceL2Status{
		Status: metallbv1beta1.MetalLBServiceL2Status{
			ServiceNamespace: "test-ns",
			ServiceName:      "test-svc",
		},
	}

	key, ok := serviceL2StatusServiceKey(status)
	require.True(t, ok)
	require.Equal(t, "test-ns/test-svc", key)

	_, ok = serviceL2StatusServiceKey(&metallbv1beta1.ServiceL2Status{})
	require.False(t, ok)
}

func TestGetServiceL2StatusNode(t *testing.T) {
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		serviceL2StatusServiceIndex: indexServiceL2StatusByService,
	})
	controller := &Controller{serviceL2StatusIndexer: indexer}

	node, err := controller.getServiceL2StatusNode("test-ns", "test-svc")
	require.NoError(t, err)
	require.Empty(t, node)

	status := &metallbv1beta1.ServiceL2Status{
		ObjectMeta: metav1.ObjectMeta{Name: "l2-status", Namespace: "metallb-system"},
		Status: metallbv1beta1.MetalLBServiceL2Status{
			Node:             "worker-1",
			ServiceNamespace: "test-ns",
			ServiceName:      "test-svc",
		},
	}
	require.NoError(t, indexer.Add(status))

	node, err = controller.getServiceL2StatusNode("test-ns", "test-svc")
	require.NoError(t, err)
	require.Equal(t, "worker-1", node)

	conflictingStatus := status.DeepCopy()
	conflictingStatus.Name = "l2-status-conflict"
	conflictingStatus.Status.Node = "worker-2"
	require.NoError(t, indexer.Add(conflictingStatus))

	_, err = controller.getServiceL2StatusNode("test-ns", "test-svc")
	require.ErrorContains(t, err, "multiple announcing nodes")
}

func TestEnqueueServiceL2Status(t *testing.T) {
	controller := &Controller{
		addOrUpdateEndpointSliceQueue: newTypedRateLimitingQueue[string]("test-service-l2-status", nil),
	}
	t.Cleanup(controller.addOrUpdateEndpointSliceQueue.ShutDown)

	status := &metallbv1beta1.ServiceL2Status{
		Status: metallbv1beta1.MetalLBServiceL2Status{
			ServiceNamespace: "test-ns",
			ServiceName:      "test-svc",
		},
	}
	controller.enqueueServiceL2Status(status)

	key, shutdown := controller.addOrUpdateEndpointSliceQueue.Get()
	require.False(t, shutdown)
	require.Equal(t, "test-ns/test-svc", key)
	controller.addOrUpdateEndpointSliceQueue.Done(key)
}

func TestGetEndpointBackendForNode(t *testing.T) {
	ready := true
	notReady := false
	portName := "http"
	targetPort := int32(8080)
	worker1 := "worker-1"
	worker2 := "worker-2"
	endpointSlices := []*discoveryv1.EndpointSlice{{
		Ports: []discoveryv1.EndpointPort{{Name: &portName, Port: &targetPort}},
		Endpoints: []discoveryv1.Endpoint{
			{Addresses: []string{"10.0.0.1"}, NodeName: &worker1, Conditions: discoveryv1.EndpointConditions{Ready: &ready}},
			{Addresses: []string{"10.0.0.2"}, NodeName: &worker2, Conditions: discoveryv1.EndpointConditions{Ready: &ready}},
			{Addresses: []string{"10.0.0.3"}, NodeName: &worker1, Conditions: discoveryv1.EndpointConditions{Ready: &notReady}},
		},
	}}

	backends := getEndpointBackendForNode(endpointSlices, corev1.ServicePort{Name: portName}, "172.20.0.100", worker1)
	require.Equal(t, []string{"10.0.0.1:8080"}, backends)
	require.Equal(t, "node-worker-1", externalVIPNodeLSP(endpointSlices, corev1.ServicePort{Name: portName}, "172.20.0.100", worker1))
	require.Empty(t, externalVIPNodeLSP(endpointSlices, corev1.ServicePort{Name: portName}, "172.20.0.100", "worker-3"))
}

func TestClearLoadBalancerVIPExternalTrafficLocal(t *testing.T) {
	fakeController := newFakeController(t)
	service := &corev1.Service{
		Spec: corev1.ServiceSpec{
			Type:                  corev1.ServiceTypeLoadBalancer,
			ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyTypeCluster,
			Ports: []corev1.ServicePort{{
				Port:     80,
				Protocol: corev1.ProtocolTCP,
			}},
		},
		Status: corev1.ServiceStatus{
			LoadBalancer: corev1.LoadBalancerStatus{
				Ingress: []corev1.LoadBalancerIngress{{IP: "10.0.0.10"}},
			},
		},
	}

	fakeController.mockOvnClient.EXPECT().
		SetLoadBalancerVIPExternalTrafficLocal("tcp-lb", "10.0.0.10:80", "").
		Return(nil)

	err := fakeController.fakeController.clearLoadBalancerVIPExternalTrafficLocal(
		service, "tcp-lb", "udp-lb", "sctp-lb",
	)
	require.NoError(t, err)

	service.Spec.ExternalTrafficPolicy = corev1.ServiceExternalTrafficPolicyTypeLocal
	require.NoError(t, fakeController.fakeController.clearLoadBalancerVIPExternalTrafficLocal(
		service, "tcp-lb", "udp-lb", "sctp-lb",
	))
}
