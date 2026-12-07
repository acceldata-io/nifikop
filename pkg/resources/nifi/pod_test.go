package nifi

import (
	"testing"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"

	v1 "github.com/konpyutaika/nifikop/api/v1"
	"github.com/konpyutaika/nifikop/pkg/util"
)

func TestPodSecurityContext(t *testing.T) {
	seccomp := &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
	userID := int64(56096)
	groupID := int64(56097)

	tests := []struct {
		name        string
		podPolicy   v1.PodPolicy
		nodeConfig  *v1.NodeConfig
		wantRunAs   *int64
		wantFSGroup *int64
	}{
		{
			name:        "defaults to 1000",
			podPolicy:   v1.PodPolicy{},
			nodeConfig:  &v1.NodeConfig{},
			wantRunAs:   util.Int64Pointer(1000),
			wantFSGroup: util.Int64Pointer(1000),
		},
		{
			name:        "uses node config ids",
			podPolicy:   v1.PodPolicy{},
			nodeConfig:  &v1.NodeConfig{RunAsUser: &userID, FSGroup: &groupID},
			wantRunAs:   &userID,
			wantFSGroup: &groupID,
		},
		{
			name:        "omit default ids",
			podPolicy:   v1.PodPolicy{OmitDefaultSecurityIds: true},
			nodeConfig:  &v1.NodeConfig{},
			wantRunAs:   nil,
			wantFSGroup: nil,
		},
		{
			name:        "omit default ids, node config ids set",
			podPolicy:   v1.PodPolicy{OmitDefaultSecurityIds: true},
			nodeConfig:  &v1.NodeConfig{RunAsUser: &userID, FSGroup: &groupID},
			wantRunAs:   &userID,
			wantFSGroup: &groupID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc := podSecurityContext(tt.podPolicy, tt.nodeConfig, seccomp)

			assert.Equal(t, tt.wantRunAs, sc.RunAsUser)
			assert.Equal(t, tt.wantFSGroup, sc.FSGroup)
			assert.Equal(t, util.BoolPointer(true), sc.RunAsNonRoot)
			assert.Equal(t, seccomp, sc.SeccompProfile)
		})
	}
}
