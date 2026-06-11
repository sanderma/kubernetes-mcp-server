package portforward

import (
	"github.com/containers/kubernetes-mcp-server/pkg/api"
	"github.com/containers/kubernetes-mcp-server/pkg/toolsets"
)

// Toolset provides port-forward management tools for Kubernetes pods and services.
type Toolset struct{}

var _ api.Toolset = (*Toolset)(nil)

func (t *Toolset) GetName() string {
	return "portforward"
}

func (t *Toolset) GetDescription() string {
	return "Start and stop port-forward tunnels to Kubernetes Pods and Services"
}

func (t *Toolset) GetTools(_ api.Openshift) []api.ServerTool {
	return initPortForward()
}

func (t *Toolset) GetPrompts() []api.ServerPrompt                     { return nil }
func (t *Toolset) GetResources() []api.ServerResource                 { return nil }
func (t *Toolset) GetResourceTemplates() []api.ServerResourceTemplate { return nil }

func init() {
	toolsets.Register(&Toolset{})
}
