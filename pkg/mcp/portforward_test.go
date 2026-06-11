package mcp

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/suite"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/streaming/pkg/httpstream"
	"k8s.io/streaming/pkg/httpstream/spdy"

	"github.com/containers/kubernetes-mcp-server/internal/test"
)

type PortForwardSuite struct {
	BaseMcpSuite
	mockServer *test.MockServer
}

func (s *PortForwardSuite) SetupTest() {
	s.BaseMcpSuite.SetupTest()
	s.mockServer = test.NewMockServer()

	// Build a discovery handler that includes services so the AccessControlRoundTripper
	// can resolve the GVK for service API calls.
	discoveryHandler := test.NewDiscoveryClientHandler()
	discoveryHandler.APIResourceLists = []metav1.APIResourceList{
		{
			GroupVersion: "v1",
			APIResources: []metav1.APIResource{
				{Name: "nodes", Kind: "Node", Namespaced: false, Verbs: metav1.Verbs{"get", "list", "watch"}},
				{Name: "pods", Kind: "Pod", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch", "create", "update", "patch", "delete"}},
				{Name: "services", Kind: "Service", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}},
			},
		},
		{
			GroupVersion: "apps/v1",
			APIResources: []metav1.APIResource{
				{Name: "deployments", Kind: "Deployment", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch", "create", "update", "patch", "delete"}},
			},
		},
	}
	s.mockServer.Handle(discoveryHandler)
	s.Cfg.KubeConfig = s.mockServer.KubeconfigFile(s.T())
	s.Cfg.Toolsets = append(s.Cfg.Toolsets, "portforward")
}

func (s *PortForwardSuite) TearDownTest() {
	s.BaseMcpSuite.TearDownTest()
	if s.mockServer != nil {
		s.mockServer.Close()
	}
}

// newPortForwardHandler returns an HTTP handler that accepts SPDY port-forward upgrades.
// It keeps the SPDY connection open, draining any streams, until the request context is done.
func newPortForwardHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if !strings.HasSuffix(req.URL.Path, "/portforward") {
			return
		}
		_, err := httpstream.Handshake(req, w, []string{"portforward.k8s.io"})
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		upgrader := spdy.NewResponseUpgrader()
		conn := upgrader.UpgradeResponse(w, req, func(stream httpstream.Stream, replySent <-chan struct{}) error {
			go func() { _, _ = io.Copy(io.Discard, stream) }()
			return nil
		})
		if conn == nil {
			return
		}
		defer func() { _ = conn.Close() }()
		<-req.Context().Done()
	}
}

// TestPortForwardToolsRegistered verifies the portforward toolset exposes the expected tools.
func (s *PortForwardSuite) TestPortForwardToolsRegistered() {
	s.InitMcpClient()
	tools, err := s.ListTools()
	s.Require().NoError(err, "ListTools should not return an error")
	s.Require().NotNil(tools, "ListTools should return a result")

	names := make([]string, 0, len(tools.Tools))
	for _, t := range tools.Tools {
		names = append(names, t.Name)
	}
	s.Run("port_forward tool is present", func() {
		s.Contains(names, "port_forward")
	})
	s.Run("stop_port_forward tool is present", func() {
		s.Contains(names, "stop_port_forward")
	})
}

// TestPortForwardInvalidResource verifies that malformed resource strings are rejected.
func (s *PortForwardSuite) TestPortForwardInvalidResource() {
	s.InitMcpClient()

	s.Run("resource without slash returns error", func() {
		result, err := s.CallTool("port_forward", map[string]interface{}{
			"namespace": "default",
			"resource":  "justnoslash",
			"ports":     "8080:80",
		})
		s.Require().NotNil(result)
		s.Nil(err)
		s.Truef(result.IsError, "expected tool error, got: %v", result.Content)
		s.Contains(result.Content[0].(*mcp.TextContent).Text, "invalid resource format")
	})

	s.Run("unsupported resource type returns error", func() {
		result, err := s.CallTool("port_forward", map[string]interface{}{
			"namespace": "default",
			"resource":  "deployment/my-deploy",
			"ports":     "8080:80",
		})
		s.Require().NotNil(result)
		s.Nil(err)
		s.Truef(result.IsError, "expected tool error, got: %v", result.Content)
		s.Contains(result.Content[0].(*mcp.TextContent).Text, "unsupported resource type")
	})

	s.Run("empty resource name returns error", func() {
		result, err := s.CallTool("port_forward", map[string]interface{}{
			"namespace": "default",
			"resource":  "pod/",
			"ports":     "8080:80",
		})
		s.Require().NotNil(result)
		s.Nil(err)
		s.Truef(result.IsError, "expected tool error, got: %v", result.Content)
		s.Contains(result.Content[0].(*mcp.TextContent).Text, "invalid resource format")
	})
}

// TestPortForwardServiceNoPods verifies the service-resolution path returns a clear error
// when the service has no Running pods.
func (s *PortForwardSuite) TestPortForwardServiceNoPods() {
	s.mockServer.Handle(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/v1/namespaces/default/services/my-svc":
			test.WriteObject(w, &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "my-svc"},
				Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": "my-app"}},
			})
		case "/api/v1/namespaces/default/pods":
			// Return a pod that is not Running (Pending), so resolution fails.
			test.WriteObject(w, &corev1.PodList{
				Items: []corev1.Pod{
					{
						ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pending-pod"},
						Status:     corev1.PodStatus{Phase: corev1.PodPending},
					},
				},
			})
		}
	}))
	s.InitMcpClient()

	result, err := s.CallTool("port_forward", map[string]interface{}{
		"namespace": "default",
		"resource":  "service/my-svc",
		"ports":     "8080:80",
	})
	s.Require().NotNil(result)
	s.Nil(err)
	s.Run("returns error when no Running pod is found", func() {
		s.Truef(result.IsError, "expected tool error, got: %v", result.Content)
		s.Contains(result.Content[0].(*mcp.TextContent).Text, "no Running pods found")
	})
}

// TestPortForwardServiceNoSelector verifies the error when a service has no pod selector.
func (s *PortForwardSuite) TestPortForwardServiceNoSelector() {
	s.mockServer.Handle(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/v1/namespaces/default/services/headless-svc" {
			test.WriteObject(w, &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "headless-svc"},
				Spec:       corev1.ServiceSpec{Selector: nil},
			})
		}
	}))
	s.InitMcpClient()

	result, err := s.CallTool("port_forward", map[string]interface{}{
		"namespace": "default",
		"resource":  "service/headless-svc",
		"ports":     "8080:80",
	})
	s.Require().NotNil(result)
	s.Nil(err)
	s.Run("returns error for service with no selector", func() {
		s.Truef(result.IsError, "expected tool error, got: %v", result.Content)
		s.Contains(result.Content[0].(*mcp.TextContent).Text, "has no pod selector")
	})
}

// TestStopPortForwardNotFound verifies that stopping a non-existent ID returns an error.
func (s *PortForwardSuite) TestStopPortForwardNotFound() {
	s.InitMcpClient()

	result, err := s.CallTool("stop_port_forward", map[string]interface{}{
		"id": "00000000-0000-0000-0000-000000000000",
	})
	s.Require().NotNil(result)
	s.Nil(err)
	s.Run("returns error for unknown ID", func() {
		s.Truef(result.IsError, "expected tool error, got: %v", result.Content)
		s.Contains(result.Content[0].(*mcp.TextContent).Text, "not found")
	})
}

// TestPortForwardStartAndStop tests the happy path: start a forward then stop it.
func (s *PortForwardSuite) TestPortForwardStartAndStop() {
	s.mockServer.Handle(newPortForwardHandler())
	s.InitMcpClient()

	// Use port 0 so the OS picks a free local port.
	startResult, err := s.CallTool("port_forward", map[string]interface{}{
		"namespace": "default",
		"resource":  "pod/my-pod",
		"ports":     "0:80",
	})
	s.Require().NotNil(startResult)
	s.Require().Nil(err)

	s.Run("port_forward succeeds", func() {
		s.Falsef(startResult.IsError, "port_forward should succeed, got: %v", startResult.Content)
	})

	text := startResult.Content[0].(*mcp.TextContent).Text
	s.Run("response contains ID", func() {
		s.Contains(text, "ID:")
	})
	s.Run("response contains port mapping", func() {
		s.Contains(text, "→80")
	})

	// Extract the ID from the response text (format: "ID: <uuid>").
	var forwardID string
	for _, line := range strings.Split(text, "\n") {
		if after, ok := strings.CutPrefix(line, "ID: "); ok {
			forwardID = strings.TrimSpace(after)
			break
		}
	}
	s.Require().NotEmpty(forwardID, "could not extract forward ID from response: %s", text)

	// Stop the forward and verify it succeeds.
	stopResult, err := s.CallTool("stop_port_forward", map[string]interface{}{
		"id": forwardID,
	})
	s.Require().NotNil(stopResult)
	s.Require().Nil(err)
	s.Run("stop_port_forward succeeds", func() {
		s.Falsef(stopResult.IsError, "stop_port_forward should succeed, got: %v", stopResult.Content)
	})
	s.Run("stop response mentions the ID", func() {
		s.Contains(stopResult.Content[0].(*mcp.TextContent).Text, forwardID)
	})

	// Stopping the same ID a second time should fail.
	stopAgain, err := s.CallTool("stop_port_forward", map[string]interface{}{
		"id": forwardID,
	})
	s.Require().NotNil(stopAgain)
	s.Require().Nil(err)
	s.Run("second stop returns not-found error", func() {
		s.Truef(stopAgain.IsError, "expected error on second stop, got: %v", stopAgain.Content)
		s.Contains(stopAgain.Content[0].(*mcp.TextContent).Text, "not found")
	})
}

func TestPortForward(t *testing.T) {
	suite.Run(t, new(PortForwardSuite))
}
