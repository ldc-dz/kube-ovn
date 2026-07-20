package controller

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	kubevirtv1 "kubevirt.io/api/core/v1"
	"kubevirt.io/client-go/kubecli"

	mockovs "github.com/kubeovn/kube-ovn/mocks/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
)

func TestMigrationNeedsLSPSetup(t *testing.T) {
	active := []kubevirtv1.VirtualMachineInstanceMigrationPhase{
		kubevirtv1.MigrationPending,
		kubevirtv1.MigrationScheduling,
		kubevirtv1.MigrationScheduled,
		kubevirtv1.MigrationPreparingTarget,
		kubevirtv1.MigrationTargetReady,
		kubevirtv1.MigrationRunning,
		kubevirtv1.MigrationWaitingForSync,
		kubevirtv1.MigrationSynchronizing,
	}
	for _, phase := range active {
		t.Run(string(phase), func(t *testing.T) {
			assert.True(t, migrationNeedsLSPSetup(phase))
		})
	}

	inactive := []kubevirtv1.VirtualMachineInstanceMigrationPhase{
		kubevirtv1.MigrationPhaseUnset,
		kubevirtv1.MigrationSucceeded,
		kubevirtv1.MigrationFailed,
	}
	for _, phase := range inactive {
		t.Run(string(phase), func(t *testing.T) {
			assert.False(t, migrationNeedsLSPSetup(phase))
		})
	}
}

func newVMIMigrationController(t *testing.T, migration *kubevirtv1.VirtualMachineInstanceMigration, vmi *kubevirtv1.VirtualMachineInstance, pods ...*corev1.Pod) (*Controller, *mockovs.MockNbClient) {
	t.Helper()
	mockController := gomock.NewController(t)
	kubevirtClient := kubecli.NewMockKubevirtClient(mockController)
	migrationClient := kubecli.NewMockVirtualMachineInstanceMigrationInterface(mockController)
	vmiClient := kubecli.NewMockVirtualMachineInstanceInterface(mockController)
	ovnClient := mockovs.NewMockNbClient(mockController)

	kubevirtClient.EXPECT().VirtualMachineInstanceMigration(migration.Namespace).Return(migrationClient).AnyTimes()
	kubevirtClient.EXPECT().VirtualMachineInstance(migration.Namespace).Return(vmiClient).AnyTimes()
	migrationClient.EXPECT().Get(gomock.Any(), migration.Name, metav1.GetOptions{}).Return(migration, nil).AnyTimes()
	vmiClient.EXPECT().Get(gomock.Any(), vmi.Name, metav1.GetOptions{}).Return(vmi, nil).AnyTimes()

	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, pod := range pods {
		require.NoError(t, indexer.Add(pod))
	}
	return &Controller{
		config:      &Configuration{KubevirtClient: kubevirtClient},
		podsLister:  corelisters.NewPodLister(indexer),
		OVNNbClient: ovnClient,
	}, ovnClient
}

func migrationFixture(phase kubevirtv1.VirtualMachineInstanceMigrationPhase) (*kubevirtv1.VirtualMachineInstanceMigration, *kubevirtv1.VirtualMachineInstance) {
	migration := &kubevirtv1.VirtualMachineInstanceMigration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "tenant",
			Name:      "migration",
			UID:       types.UID("migration-uid"),
		},
		Spec:   kubevirtv1.VirtualMachineInstanceMigrationSpec{VMIName: "worker"},
		Status: kubevirtv1.VirtualMachineInstanceMigrationStatus{Phase: phase},
	}
	vmi := &kubevirtv1.VirtualMachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant", Name: "worker"},
		Status: kubevirtv1.VirtualMachineInstanceStatus{
			NodeName: "node-a",
		},
	}
	return migration, vmi
}

func migrationTargetPod(name string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "tenant",
			Name:      name,
			Labels: map[string]string{
				kubevirtv1.MigrationJobLabel: "migration-uid",
				"kubevirt.io":                "virt-launcher",
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-b"},
		Status: corev1.PodStatus{Phase: phase},
	}
}

func TestActiveMigrationTargetPod(t *testing.T) {
	active := migrationTargetPod("active", corev1.PodPending)
	terminating := migrationTargetPod("terminating", corev1.PodRunning)
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	failed := migrationTargetPod("failed", corev1.PodFailed)

	selected, err := activeMigrationTargetPod([]*corev1.Pod{terminating, failed, active})
	require.NoError(t, err)
	assert.Same(t, active, selected)

	_, err = activeMigrationTargetPod([]*corev1.Pod{terminating, failed})
	require.Error(t, err)
	_, err = activeMigrationTargetPod([]*corev1.Pod{active, migrationTargetPod("duplicate", corev1.PodRunning)})
	require.Error(t, err)
}

func TestPendingMigrationReconcilesAndRetriesPartialPorts(t *testing.T) {
	migration, vmi := migrationFixture(kubevirtv1.MigrationPending)
	controller, ovnClient := newVMIMigrationController(t, migration, vmi, migrationTargetPod("target", corev1.PodPending))
	ports := []ovnnb.LogicalSwitchPort{{Name: "worker-primary"}, {Name: "worker-secondary"}}
	ovnClient.EXPECT().ListNormalLogicalSwitchPorts(false, map[string]string{"pod": "tenant/worker"}).Return(ports, nil).Times(2)
	ovnClient.EXPECT().SetLogicalSwitchPortMigrateOptionsOwned("worker-primary", "node-a", "node-b", "migration-uid").Return(nil).Times(2)
	ovnClient.EXPECT().SetLogicalSwitchPortMigrateOptionsOwned("worker-secondary", "node-a", "node-b", "migration-uid").Return(errors.New("transient update failure"))
	ovnClient.EXPECT().SetLogicalSwitchPortMigrateOptionsOwned("worker-secondary", "node-a", "node-b", "migration-uid").Return(nil)

	require.Error(t, controller.handleAddOrUpdateVMIMigration("tenant/migration"))
	require.NoError(t, controller.handleAddOrUpdateVMIMigration("tenant/migration"))
}

func TestPendingMigrationWithoutTargetRetries(t *testing.T) {
	migration, vmi := migrationFixture(kubevirtv1.MigrationPending)
	controller, ovnClient := newVMIMigrationController(t, migration, vmi)
	ovnClient.EXPECT().ListNormalLogicalSwitchPorts(false, map[string]string{"pod": "tenant/worker"}).Return([]ovnnb.LogicalSwitchPort{{Name: "worker-primary"}}, nil)

	require.Error(t, controller.handleAddOrUpdateVMIMigration("tenant/migration"))
}

func TestFailedMigrationWithNilVMIStateResetsOwnedPorts(t *testing.T) {
	migration, vmi := migrationFixture(kubevirtv1.MigrationFailed)
	controller, ovnClient := newVMIMigrationController(t, migration, vmi)
	ovnClient.EXPECT().ListNormalLogicalSwitchPorts(false, map[string]string{"pod": "tenant/worker"}).Return([]ovnnb.LogicalSwitchPort{{Name: "worker-primary"}}, nil)
	ovnClient.EXPECT().ResetLogicalSwitchPortMigrateOptionsOwned("worker-primary", "migration-uid", true).Return(nil)
	require.NoError(t, controller.handleAddOrUpdateVMIMigration("tenant/migration"))
}

func TestDeletedMigrationNotFoundUsesTombstoneSnapshot(t *testing.T) {
	tests := []struct {
		name           string
		phase          kubevirtv1.VirtualMachineInstanceMigrationPhase
		migratedFailed bool
	}{
		{name: "active cancellation rolls back", phase: kubevirtv1.MigrationPending, migratedFailed: true},
		{name: "coalesced succeeded delete commits target", phase: kubevirtv1.MigrationSucceeded, migratedFailed: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			migration, vmi := migrationFixture(tt.phase)
			now := metav1.Now()
			migration.DeletionTimestamp = &now
			controller, ovnClient := newVMIMigrationController(t, migration, vmi)

			notFound := k8serrors.NewNotFound(schema.GroupResource{Group: kubevirtv1.GroupVersion.Group, Resource: "virtualmachineinstancemigrations"}, migration.Name)
			vmiNotFound := k8serrors.NewNotFound(schema.GroupResource{Group: kubevirtv1.GroupVersion.Group, Resource: "virtualmachineinstances"}, vmi.Name)
			mockController := gomock.NewController(t)
			kubevirtClient := kubecli.NewMockKubevirtClient(mockController)
			deletedMigrationClient := kubecli.NewMockVirtualMachineInstanceMigrationInterface(mockController)
			vmiClient := kubecli.NewMockVirtualMachineInstanceInterface(mockController)
			kubevirtClient.EXPECT().VirtualMachineInstanceMigration(migration.Namespace).Return(deletedMigrationClient)
			kubevirtClient.EXPECT().VirtualMachineInstance(migration.Namespace).Return(vmiClient)
			deletedMigrationClient.EXPECT().Get(gomock.Any(), migration.Name, metav1.GetOptions{}).Return(nil, notFound)
			vmiClient.EXPECT().Get(gomock.Any(), vmi.Name, metav1.GetOptions{}).Return(nil, vmiNotFound)
			controller.config.KubevirtClient = kubevirtClient
			controller.deletedVMIMigrations.Store("tenant/migration", migration.DeepCopy())

			ovnClient.EXPECT().ListNormalLogicalSwitchPorts(false, map[string]string{"pod": "tenant/worker"}).Return([]ovnnb.LogicalSwitchPort{{Name: "worker-primary"}}, nil)
			ovnClient.EXPECT().ResetLogicalSwitchPortMigrateOptionsOwned("worker-primary", "migration-uid", tt.migratedFailed).Return(nil)
			require.NoError(t, controller.handleAddOrUpdateVMIMigration("tenant/migration"))
			_, exists := controller.deletedVMIMigrations.Load("tenant/migration")
			assert.False(t, exists)
		})
	}
}

func TestEnqueueDeleteVMIMigrationPreservesSnapshot(t *testing.T) {
	migration, _ := migrationFixture(kubevirtv1.MigrationPending)
	controller := &Controller{addOrUpdateVMIMigrationQueue: newTypedRateLimitingQueue[string]("delete-vmim-test", nil)}
	t.Cleanup(controller.addOrUpdateVMIMigrationQueue.ShutDown)

	controller.enqueueDeleteVMIMigration(cache.DeletedFinalStateUnknown{Key: "tenant/migration", Obj: migration})
	assert.Equal(t, 1, controller.addOrUpdateVMIMigrationQueue.Len())
	stored, ok := controller.deletedVMIMigrations.Load("tenant/migration")
	require.True(t, ok)
	snapshot := stored.(*kubevirtv1.VirtualMachineInstanceMigration)
	assert.NotSame(t, migration, snapshot)
	assert.False(t, snapshot.DeletionTimestamp.IsZero())
}

func TestLiveVMIMigrationUIDs(t *testing.T) {
	mockController := gomock.NewController(t)
	kubevirtClient := kubecli.NewMockKubevirtClient(mockController)
	migrationClient := kubecli.NewMockVirtualMachineInstanceMigrationInterface(mockController)
	kubevirtClient.EXPECT().VirtualMachineInstanceMigration("tenant").Return(migrationClient)
	migrationClient.EXPECT().List(gomock.Any(), metav1.ListOptions{}).Return(&kubevirtv1.VirtualMachineInstanceMigrationList{
		Items: []kubevirtv1.VirtualMachineInstanceMigration{
			{
				ObjectMeta: metav1.ObjectMeta{UID: types.UID("current-uid")},
				Spec:       kubevirtv1.VirtualMachineInstanceMigrationSpec{VMIName: "worker"},
			},
			{
				ObjectMeta: metav1.ObjectMeta{UID: types.UID("other-uid")},
				Spec:       kubevirtv1.VirtualMachineInstanceMigrationSpec{VMIName: "other-worker"},
			},
		},
	}, nil)
	controller := &Controller{config: &Configuration{KubevirtClient: kubevirtClient}}

	uids, err := controller.liveVMIMigrationUIDs("tenant", "worker")
	require.NoError(t, err)
	assert.Equal(t, []string{"current-uid"}, uids)
}
