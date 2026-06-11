package portforward

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sportforward "k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/utils/ptr"

	"github.com/containers/kubernetes-mcp-server/pkg/api"
)

// activeForward holds the stop channel for a running port-forward session.
type activeForward struct {
	stopCh chan struct{}
}

var (
	forwardsMu sync.RWMutex
	forwards   = make(map[string]*activeForward)
)

// portForwardResult is the structured response from a successful port_forward call.
type portForwardResult struct {
	ID    string        `json:"id"`
	Ports []portMapping `json:"ports"`
}

type portMapping struct {
	Local  uint16 `json:"local"`
	Remote uint16 `json:"remote"`
}

func initPortForward() []api.ServerTool {
	return []api.ServerTool{
		{
			Tool: api.Tool{
				Name: "port_forward",
				Description: "Forward a local port to a port on a Kubernetes Pod or Service. " +
					"For services, a Running pod is selected automatically via the service's selector. " +
					"Returns an ID that can be passed to stop_port_forward to terminate the tunnel.",
				InputSchema: &jsonschema.Schema{
					Type: "object",
					Properties: map[string]*jsonschema.Schema{
						"namespace": {
							Type:        "string",
							Description: "Namespace of the target pod or service",
						},
						"resource": {
							Type:        "string",
							Description: "Target resource in the form 'pod/<name>' or 'service/<name>'",
						},
						"ports": {
							Type: "string",
							Description: "Port specification in kubectl style: 'localPort:remotePort' (e.g. '8080:80') " +
								"or a single port number when both ports are the same (e.g. '8080'). " +
								"Use '0:remotePort' to let the OS pick a free local port.",
						},
					},
					Required: []string{"namespace", "resource", "ports"},
				},
				Annotations: api.ToolAnnotations{
					Title:           "Port Forward: Start",
					ReadOnlyHint:    ptr.To(true),
					DestructiveHint: ptr.To(false),
					IdempotentHint:  ptr.To(false),
					OpenWorldHint:   ptr.To(true),
				},
			},
			Handler: portForwardStart,
		},
		{
			Tool: api.Tool{
				Name:        "stop_port_forward",
				Description: "Stop an active port-forward tunnel previously started with port_forward.",
				InputSchema: &jsonschema.Schema{
					Type: "object",
					Properties: map[string]*jsonschema.Schema{
						"id": {
							Type:        "string",
							Description: "Port-forward session ID returned by port_forward",
						},
					},
					Required: []string{"id"},
				},
				Annotations: api.ToolAnnotations{
					Title:           "Port Forward: Stop",
					ReadOnlyHint:    ptr.To(true),
					DestructiveHint: ptr.To(false),
					IdempotentHint:  ptr.To(true),
					OpenWorldHint:   ptr.To(false),
				},
			},
			Handler: portForwardStop,
		},
	}
}

func portForwardStart(params api.ToolHandlerParams) (*api.ToolCallResult, error) {
	p := api.WrapParams(params)
	namespace := p.RequiredString("namespace")
	resource := p.RequiredString("resource")
	ports := p.RequiredString("ports")
	if err := p.Err(); err != nil {
		return api.NewToolCallResult("", fmt.Errorf("port_forward: %w", err)), nil
	}

	resourceType, resourceName, err := parseResource(resource)
	if err != nil {
		return api.NewToolCallResult("", err), nil
	}

	podName, err := resolvePodName(params, namespace, resourceType, resourceName)
	if err != nil {
		return api.NewToolCallResult("", err), nil
	}

	pfURL := params.CoreV1().RESTClient().
		Post().
		Resource("pods").
		Namespace(namespace).
		Name(podName).
		SubResource("portforward").
		URL()

	restCfg := params.RESTConfig()
	transport, upgrader, err := spdy.RoundTripperFor(restCfg)
	if err != nil {
		return api.NewToolCallResult("", fmt.Errorf("port_forward: failed to create transport: %w", err)), nil
	}

	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, pfURL)

	stopCh := make(chan struct{})
	readyCh := make(chan struct{})
	var errOut bytes.Buffer

	fw, err := k8sportforward.New(dialer, []string{ports}, stopCh, readyCh, io.Discard, &errOut)
	if err != nil {
		return api.NewToolCallResult("", fmt.Errorf("port_forward: failed to create forwarder: %w", err)), nil
	}

	id := uuid.New().String()
	af := &activeForward{stopCh: stopCh}

	// Pre-insert so the cleanup goroutine finds the entry even if it runs first.
	forwardsMu.Lock()
	forwards[id] = af
	forwardsMu.Unlock()

	// forwardErrCh is buffered so the goroutine never blocks after we return.
	forwardErrCh := make(chan error, 1)
	go func() {
		err := fw.ForwardPorts()
		forwardErrCh <- err
		forwardsMu.Lock()
		delete(forwards, id)
		forwardsMu.Unlock()
	}()

	const readyTimeout = 30 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), readyTimeout)
	defer cancel()

	select {
	case <-readyCh:
		// Port-forward is ready and local listeners are bound.

	case fwErr := <-forwardErrCh:
		forwardsMu.Lock()
		delete(forwards, id)
		forwardsMu.Unlock()
		if fwErr == nil {
			fwErr = fmt.Errorf("port forward terminated before becoming ready")
		}
		if msg := strings.TrimSpace(errOut.String()); msg != "" {
			return api.NewToolCallResult("", fmt.Errorf("port_forward failed: %w (%s)", fwErr, msg)), nil
		}
		return api.NewToolCallResult("", fmt.Errorf("port_forward failed: %w", fwErr)), nil

	case <-ctx.Done():
		close(stopCh)
		forwardsMu.Lock()
		delete(forwards, id)
		forwardsMu.Unlock()
		return api.NewToolCallResult("", fmt.Errorf("port_forward timed out waiting to become ready after %s", readyTimeout)), nil
	}

	actualPorts, err := fw.GetPorts()
	if err != nil {
		close(stopCh)
		forwardsMu.Lock()
		delete(forwards, id)
		forwardsMu.Unlock()
		return api.NewToolCallResult("", fmt.Errorf("port_forward: failed to retrieve bound ports: %w", err)), nil
	}

	result := &portForwardResult{
		ID:    id,
		Ports: make([]portMapping, 0, len(actualPorts)),
	}
	portDescs := make([]string, 0, len(actualPorts))
	for _, fp := range actualPorts {
		result.Ports = append(result.Ports, portMapping{Local: fp.Local, Remote: fp.Remote})
		portDescs = append(portDescs, fmt.Sprintf("%d→%d", fp.Local, fp.Remote))
	}

	text := fmt.Sprintf("Port forward started successfully.\nID: %s\nPorts (local→remote): %s",
		id, strings.Join(portDescs, ", "))
	return api.NewToolCallResultFull(text, result, nil), nil
}

func portForwardStop(params api.ToolHandlerParams) (*api.ToolCallResult, error) {
	p := api.WrapParams(params)
	id := p.RequiredString("id")
	if err := p.Err(); err != nil {
		return api.NewToolCallResult("", err), nil
	}

	forwardsMu.Lock()
	af, ok := forwards[id]
	if ok {
		delete(forwards, id)
	}
	forwardsMu.Unlock()

	if !ok {
		return api.NewToolCallResult("", fmt.Errorf("port forward with ID %q not found", id)), nil
	}

	close(af.stopCh)
	return api.NewToolCallResult(fmt.Sprintf("Port forward %s stopped successfully.", id), nil), nil
}

// parseResource splits "pod/<name>" or "service/<name>" into its components.
func parseResource(resource string) (resourceType, resourceName string, err error) {
	parts := strings.SplitN(resource, "/", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[1]) == "" {
		return "", "", fmt.Errorf("invalid resource format %q: expected 'pod/<name>' or 'service/<name>'", resource)
	}
	resourceType = strings.ToLower(strings.TrimSpace(parts[0]))
	resourceName = strings.TrimSpace(parts[1])
	switch resourceType {
	case "pod", "service":
	default:
		return "", "", fmt.Errorf("unsupported resource type %q: must be 'pod' or 'service'", resourceType)
	}
	return resourceType, resourceName, nil
}

// resolvePodName returns the pod name for the given resource.
// For pod resources, the name is returned directly.
// For service resources, the first Running pod matching the service's selector is returned.
func resolvePodName(params api.ToolHandlerParams, namespace, resourceType, resourceName string) (string, error) {
	if resourceType == "pod" {
		return resourceName, nil
	}

	svc, err := params.CoreV1().Services(namespace).Get(params.Context, resourceName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to get service %s/%s: %w", namespace, resourceName, err)
	}

	if len(svc.Spec.Selector) == 0 {
		return "", fmt.Errorf("service %s/%s has no pod selector", namespace, resourceName)
	}

	pods, err := params.CoreV1().Pods(namespace).List(params.Context, metav1.ListOptions{
		LabelSelector: labelsToSelector(svc.Spec.Selector),
	})
	if err != nil {
		return "", fmt.Errorf("failed to list pods for service %s/%s: %w", namespace, resourceName, err)
	}

	for i := range pods.Items {
		if pods.Items[i].Status.Phase == corev1.PodRunning {
			return pods.Items[i].Name, nil
		}
	}

	return "", fmt.Errorf("no Running pods found for service %s/%s", namespace, resourceName)
}

// labelsToSelector converts a label map to a Kubernetes label selector string.
func labelsToSelector(labels map[string]string) string {
	parts := make([]string, 0, len(labels))
	for k, v := range labels {
		parts = append(parts, fmt.Sprintf("%s=%s", k, v))
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}
