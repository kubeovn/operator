package manager

import (
	"context"
	"fmt"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	ctrlmanager "sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	operatorv1alpha1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/controller"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

func newScheme() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("add Kubernetes types to scheme: %w", err)
	}
	if err := apiextensionsv1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("add apiextensions types to scheme: %w", err)
	}
	if err := admissionregistrationv1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("add admissionregistration types to scheme: %w", err)
	}
	if err := operatorv1alpha1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("add operator types to scheme: %w", err)
	}
	return scheme, nil
}

func managerOptions(opts Options, scheme *runtime.Scheme) ctrlmanager.Options {
	return ctrlmanager.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: "0",
		},
		HealthProbeBindAddress:        opts.HealthProbeBindAddress,
		LivenessEndpointName:          "/healthz",
		ReadinessEndpointName:         "/readyz",
		LeaderElection:                opts.LeaderElection,
		LeaderElectionID:              LeaderElectionID,
		LeaderElectionResourceLock:    "leases",
		LeaderElectionNamespace:       opts.Namespace,
		LeaderElectionReleaseOnCancel: true,
		Cache: cache.Options{
			ReaderFailOnMissingInformer: true,
			DefaultTransform:            cache.TransformStripManagedFields(),
		},
		Logger: klog.NewKlogr(),
	}
}

// Run starts the Operator manager. The direct client is used for live reads
// and writes by the Network Controller, readiness checks and database adapter;
// the manager cache exists only for event delivery through metadata-only
// informers.
func Run(ctx context.Context, opts Options) error {
	if err := opts.validate(); err != nil {
		return err
	}
	restConfig, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("load Kubernetes configuration: %w", err)
	}
	scheme, err := newScheme()
	if err != nil {
		return err
	}
	direct, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("create direct Kubernetes client: %w", err)
	}
	bundle, err := release.Load(opts.ReleasePath)
	if err != nil {
		return fmt.Errorf("load release manifest %s: %w", opts.ReleasePath, err)
	}
	database, err := raft.New(restConfig, direct)
	if err != nil {
		return fmt.Errorf("initialize OVN database adapter: %w", err)
	}
	reconciler := controller.New(direct, bundle, database)
	ready := readinessCheck{
		reader:  direct,
		timeout: 2 * time.Second,
	}
	if err := ready.Verify(ctx); err != nil {
		return fmt.Errorf("verify startup prerequisites: %w", err)
	}

	mgr, err := ctrlmanager.New(restConfig, managerOptions(opts, scheme))
	if err != nil {
		return fmt.Errorf("create controller manager: %w", err)
	}
	network := &networkController{reconciler: reconciler}
	if err := network.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("register Network Controller: %w", err)
	}
	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return fmt.Errorf("register liveness check: %w", err)
	}
	if err := mgr.AddReadyzCheck("admission-and-crds", ready.Check); err != nil {
		return fmt.Errorf("register readiness check: %w", err)
	}
	klog.InfoS("starting kube-ovn operator", "operatorVersion", bundle.OperatorVersion,
		"componentVersion", bundle.Version, "profile", bundle.ProfileID)
	if err := mgr.Start(ctx); err != nil {
		return fmt.Errorf("run controller manager: %w", err)
	}
	return nil
}
