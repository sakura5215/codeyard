package autoscaler

import (
	"context"
	"fmt"
	"os"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Kubernetes 通过 Deployment 的副本数调整执行器数量。
type Kubernetes struct {
	client     kubernetes.Interface
	namespace  string
	deployment string
}

// NewKubernetes 连接集群。namespace 为空时取自己所在的命名空间。
func NewKubernetes(namespace, deployment string) (*Kubernetes, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("autoscaler: 读取集群配置（它需要在集群内运行）: %w", err)
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("autoscaler: 创建 Kubernetes 客户端: %w", err)
	}
	if namespace == "" {
		// 自己所在的命名空间由集群写在固定的文件里。
		namespace = "default"
		if data, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
			namespace = strings.TrimSpace(string(data))
		}
	}
	return &Kubernetes{client: client, namespace: namespace, deployment: deployment}, nil
}

// Current 实现 Scaler。
func (k *Kubernetes) Current(ctx context.Context) (int32, error) {
	scale, err := k.client.AppsV1().Deployments(k.namespace).GetScale(ctx, k.deployment, metav1.GetOptions{})
	if err != nil {
		return 0, fmt.Errorf("autoscaler: 读取执行器数量: %w", err)
	}
	return scale.Spec.Replicas, nil
}

// Scale 实现 Scaler。
//
// 读出来改一个字段再写回去：写回时带着读到的版本号，别人同时改过的话这次写回不生效，下一次检查时按新数量重新判断。
func (k *Kubernetes) Scale(ctx context.Context, replicas int32) error {
	scale, err := k.client.AppsV1().Deployments(k.namespace).GetScale(ctx, k.deployment, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("autoscaler: 读取执行器数量: %w", err)
	}
	if scale.Spec.Replicas == replicas {
		return nil
	}
	scale.Spec.Replicas = replicas
	_, err = k.client.AppsV1().Deployments(k.namespace).UpdateScale(ctx, k.deployment, scale, metav1.UpdateOptions{})
	if err != nil && !apierrors.IsConflict(err) {
		return fmt.Errorf("autoscaler: 设置执行器数量为 %d: %w", replicas, err)
	}
	return nil
}
