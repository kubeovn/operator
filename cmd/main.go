package main

import (
	"os"

	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/kubeovn/kube-ovn-operator/pkg/manager"
)

var version = "dev"

func main() {
	ctrl.SetLogger(klog.NewKlogr())
	ctx := ctrl.SetupSignalHandler()
	klog.InfoS("kube-ovn-operator", "version", version)
	if err := manager.Main(ctx, os.Args[1:], os.Stderr); err != nil {
		klog.ErrorS(err, "kube-ovn-operator exited with an error")
		klog.Flush()
		os.Exit(1)
	}
	klog.Flush()
}
