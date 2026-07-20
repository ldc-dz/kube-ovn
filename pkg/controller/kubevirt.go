package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	kubevirtv1 "kubevirt.io/api/core/v1"

	"github.com/kubeovn/kube-ovn/pkg/informer"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

func (c *Controller) enqueueAddVMIMigration(obj any) {
	key := cache.MetaObjectToName(obj.(*kubevirtv1.VirtualMachineInstanceMigration)).String()
	klog.Infof("enqueue add VMI migration %s", key)
	c.addOrUpdateVMIMigrationQueue.Add(key)
}

func (c *Controller) enqueueUpdateVMIMigration(oldObj, newObj any) {
	oldVmi := oldObj.(*kubevirtv1.VirtualMachineInstanceMigration)
	newVmi := newObj.(*kubevirtv1.VirtualMachineInstanceMigration)

	if !newVmi.DeletionTimestamp.IsZero() ||
		oldVmi.Status.Phase != newVmi.Status.Phase {
		key := cache.MetaObjectToName(newVmi).String()
		klog.Infof("enqueue update VMI migration %s", key)
		c.addOrUpdateVMIMigrationQueue.Add(key)
	}
}

func (c *Controller) enqueueDeleteVMIMigration(obj any) {
	var migration *kubevirtv1.VirtualMachineInstanceMigration
	switch t := obj.(type) {
	case *kubevirtv1.VirtualMachineInstanceMigration:
		migration = t
	case cache.DeletedFinalStateUnknown:
		v, ok := t.Obj.(*kubevirtv1.VirtualMachineInstanceMigration)
		if !ok {
			klog.Warningf("unexpected object type: %T", t.Obj)
			return
		}
		migration = v
	default:
		klog.Warningf("unexpected type: %T", obj)
		return
	}

	migration = migration.DeepCopy()
	if migration.DeletionTimestamp.IsZero() {
		now := metav1.Now()
		migration.DeletionTimestamp = &now
	}
	key := cache.MetaObjectToName(migration).String()
	c.deletedVMIMigrations.Store(key, migration)
	klog.Infof("enqueue delete VMI migration %s", key)
	c.addOrUpdateVMIMigrationQueue.Add(key)
}

func (c *Controller) enqueueDeleteVM(obj any) {
	var vm *kubevirtv1.VirtualMachine
	switch t := obj.(type) {
	case *kubevirtv1.VirtualMachine:
		vm = t
	case cache.DeletedFinalStateUnknown:
		v, ok := t.Obj.(*kubevirtv1.VirtualMachine)
		if !ok {
			klog.Warningf("unexpected object type: %T", t.Obj)
			return
		}
		vm = v
	default:
		klog.Warningf("unexpected type: %T", obj)
		return
	}

	key := cache.MetaObjectToName(vm).String()
	klog.Infof("enqueue add VM %s", key)
	c.deleteVMQueue.Add(key)
}

func (c *Controller) handleDeleteVM(key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("invalid vm key: %s", key))
		return nil
	}
	vmKey := fmt.Sprintf("%s/%s", namespace, name)

	ports, err := c.OVNNbClient.ListNormalLogicalSwitchPorts(true, map[string]string{"pod": vmKey})
	if err != nil {
		klog.Errorf("failed to list lsps of vm %s: %v", vmKey, err)
		return err
	}

	for _, port := range ports {
		if err := c.config.KubeOvnClient.KubeovnV1().IPs().Delete(context.Background(), port.Name, metav1.DeleteOptions{}); err != nil {
			if !k8serrors.IsNotFound(err) {
				klog.Errorf("failed to delete ip %s, %v", port.Name, err)
				return err
			}
		}

		subnetName := port.ExternalIDs["ls"]
		if subnetName != "" {
			c.ipam.ReleaseAddressByNic(vmKey, port.Name, subnetName)
		}

		if err := c.OVNNbClient.DeleteLogicalSwitchPort(port.Name); err != nil {
			klog.Errorf("failed to delete lsp %s, %v", port.Name, err)
			return err
		}
	}

	return nil
}

func migrationNeedsLSPSetup(phase kubevirtv1.VirtualMachineInstanceMigrationPhase) bool {
	switch phase {
	case kubevirtv1.MigrationPending,
		kubevirtv1.MigrationScheduling,
		kubevirtv1.MigrationScheduled,
		kubevirtv1.MigrationPreparingTarget,
		kubevirtv1.MigrationTargetReady,
		kubevirtv1.MigrationRunning,
		kubevirtv1.MigrationWaitingForSync,
		kubevirtv1.MigrationSynchronizing:
		return true
	default:
		return false
	}
}

func activeMigrationTargetPod(pods []*corev1.Pod) (*corev1.Pod, error) {
	active := make([]*corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		if !pod.DeletionTimestamp.IsZero() {
			continue
		}
		if pod.Status.Phase != corev1.PodPending && pod.Status.Phase != corev1.PodRunning {
			continue
		}
		active = append(active, pod)
	}
	if len(active) != 1 {
		return nil, fmt.Errorf("expected one non-terminating Pending or Running target launcher pod, got %d active of %d total", len(active), len(pods))
	}
	return active[0], nil
}

func (c *Controller) setOwnedMigrationOptions(portName, sourceNode, targetNode, migrationUID string) error {
	return c.OVNNbClient.SetLogicalSwitchPortMigrateOptionsOwned(portName, sourceNode, targetNode, migrationUID)
}

func (c *Controller) resetOwnedMigrationOptions(portName, migrationUID string, migratedFailed bool) error {
	return c.OVNNbClient.ResetLogicalSwitchPortMigrateOptionsOwned(portName, migrationUID, migratedFailed)
}

func (c *Controller) handleAddOrUpdateVMIMigration(key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("invalid resource key: %s", key))
		return nil
	}

	vmiMigration, err := c.config.KubevirtClient.VirtualMachineInstanceMigration(namespace).Get(context.TODO(), name, metav1.GetOptions{})
	if err != nil {
		if !k8serrors.IsNotFound(err) {
			utilruntime.HandleError(fmt.Errorf("failed to get VMI migration by key %s: %w", key, err))
			return err
		}
		deleted, ok := c.deletedVMIMigrations.Load(key)
		if !ok {
			return nil
		}
		vmiMigration = deleted.(*kubevirtv1.VirtualMachineInstanceMigration)
	}

	vmi, err := c.config.KubevirtClient.VirtualMachineInstance(namespace).Get(context.TODO(), vmiMigration.Spec.VMIName, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) && !vmiMigration.DeletionTimestamp.IsZero() {
			vmi = &kubevirtv1.VirtualMachineInstance{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: namespace,
					Name:      vmiMigration.Spec.VMIName,
				},
			}
		} else {
			utilruntime.HandleError(fmt.Errorf("failed to get VMI by name %s: %w", vmiMigration.Spec.VMIName, err))
			return err
		}
	}

	var sourceNode string
	if vmi.Status.MigrationState != nil && vmi.Status.MigrationState.MigrationUID == vmiMigration.UID {
		klog.Infof("current vmiMigration %s status %s, target Node %s, source Node %s, target Pod %s, source Pod %s", key,
			vmiMigration.Status.Phase,
			vmi.Status.MigrationState.TargetNode,
			vmi.Status.MigrationState.SourceNode,
			vmi.Status.MigrationState.TargetPod,
			vmi.Status.MigrationState.SourcePod)
		sourceNode = vmi.Status.MigrationState.SourceNode
	} else if vmi.Status.MigrationState != nil {
		klog.Infof("current vmiMigration %s status %s, vmi MigrationState is stale", key, vmiMigration.Status.Phase)
	} else {
		klog.Infof("current vmiMigration %s status %s, vmi MigrationState is nil", key, vmiMigration.Status.Phase)
	}

	lsps, err := c.OVNNbClient.ListNormalLogicalSwitchPorts(c.config.EnableExternalVpc, map[string]string{"pod": fmt.Sprintf("%s/%s", vmi.Namespace, vmi.Name)})
	if err != nil {
		klog.Errorf("failed to list logical switch ports for vmi %s/%s, %v", vmi.Namespace, vmi.Name, err)
		return err
	}

	portNames := make([]string, 0, len(lsps))
	for _, lsp := range lsps {
		portNames = append(portNames, lsp.Name)
	}
	klog.Infof("collected port names of vmi %s, port names are %v", vmi.Name, strings.Join(portNames, ", "))

	migrationUID := string(vmiMigration.UID)
	if !vmiMigration.DeletionTimestamp.IsZero() {
		migratedFailed := vmiMigration.Status.Phase != kubevirtv1.MigrationSucceeded
		for _, portName := range portNames {
			if err := c.resetOwnedMigrationOptions(portName, migrationUID, migratedFailed); err != nil {
				return fmt.Errorf("failed to reset deleted migration lsp %s: %w", portName, err)
			}
		}
		c.deletedVMIMigrations.Delete(key)
		return nil
	}

	if migrationNeedsLSPSetup(vmiMigration.Status.Phase) {
		selector, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{
			MatchLabels: map[string]string{
				kubevirtv1.MigrationJobLabel: migrationUID,
				"kubevirt.io":                "virt-launcher",
			},
		})
		if err != nil {
			return fmt.Errorf("failed to create label selector for migration job UID %s: %w", vmiMigration.UID, err)
		}

		pods, err := c.podsLister.Pods(vmiMigration.Namespace).List(selector)
		if err != nil {
			return fmt.Errorf("failed to list target pods with migration job UID %s: %w", vmiMigration.UID, err)
		}
		targetPod, err := activeMigrationTargetPod(pods)
		if err != nil {
			return fmt.Errorf("migration job UID %s in phase %s: %w", vmiMigration.UID, vmiMigration.Status.Phase, err)
		}

		if sourceNode == "" {
			sourceNode = vmi.Status.NodeName
		}
		if sourceNode == "" || targetPod.Spec.NodeName == "" {
			return fmt.Errorf("VM pod %s/%s migration setup deferred, source node %q, target node %q not ready yet (migration job UID %s)",
				targetPod.Namespace, targetPod.Name, sourceNode, targetPod.Spec.NodeName, vmiMigration.UID)
		}
		if sourceNode == targetPod.Spec.NodeName {
			return fmt.Errorf("VM pod %s/%s migration source and target are both %s (migration job UID %s)",
				targetPod.Namespace, targetPod.Name, sourceNode, vmiMigration.UID)
		}

		klog.Infof("VM pod %s/%s is migrating from %s to %s (migration job UID: %s, phase: %s)",
			targetPod.Namespace, targetPod.Name, sourceNode, targetPod.Spec.NodeName, vmiMigration.UID, vmiMigration.Status.Phase)
		for _, portName := range portNames {
			if err := c.setOwnedMigrationOptions(portName, sourceNode, targetPod.Spec.NodeName, migrationUID); err != nil {
				return err
			}
			klog.Infof("successfully set migrate options for lsp %s from %s to %s", portName, sourceNode, targetPod.Spec.NodeName)
		}
		return nil
	}

	var migratedFailed bool
	switch vmiMigration.Status.Phase {
	case kubevirtv1.MigrationSucceeded:
		migratedFailed = false
	case kubevirtv1.MigrationFailed:
		migratedFailed = true
	default:
		return nil
	}
	for _, portName := range portNames {
		if err := c.resetOwnedMigrationOptions(portName, migrationUID, migratedFailed); err != nil {
			return fmt.Errorf("failed to clean migrate options for lsp %s: %w", portName, err)
		}
	}
	return nil
}

func (c *Controller) isKubevirtCRDInstalled() (bool, error) {
	return apiResourceExists(c.config.KubevirtClient.Discovery(),
		kubevirtv1.GroupVersion.String(),
		util.KindVirtualMachine,
		util.KindVirtualMachineInstance,
		util.KindVirtualMachineInstanceMigration,
	)
}

func (c *Controller) StartKubevirtInformerFactory(ctx context.Context, kubevirtInformerFactory informer.KubeVirtInformerFactory) {
	ticker := time.NewTicker(10 * time.Second)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				ok, err := c.isKubevirtCRDInstalled()
				if err != nil {
					klog.Errorf("checking kubevirt CRD exists: %v", err)
					continue
				}
				if ok {
					klog.Info("Start kubevirt informer")
					vmiMigrationInformer := kubevirtInformerFactory.VirtualMachineInstanceMigration()
					vmInformer := kubevirtInformerFactory.VirtualMachine()

					if c.config.EnableLiveMigrationOptimize {
						if _, err := vmiMigrationInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
							AddFunc:    c.enqueueAddVMIMigration,
							UpdateFunc: c.enqueueUpdateVMIMigration,
							DeleteFunc: c.enqueueDeleteVMIMigration,
						}); err != nil {
							util.LogFatalAndExit(err, "failed to add VMI Migration event handler")
						}
					}

					if _, err := vmInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
						DeleteFunc: c.enqueueDeleteVM,
					}); err != nil {
						util.LogFatalAndExit(err, "failed to add vm event handler")
					}
					kubevirtInformerFactory.Start(ctx.Done())
					if !cache.WaitForCacheSync(ctx.Done(), vmiMigrationInformer.HasSynced, vmInformer.HasSynced) {
						util.LogFatalAndExit(nil, "failed to wait for kubevirt caches to sync")
					}
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
}
