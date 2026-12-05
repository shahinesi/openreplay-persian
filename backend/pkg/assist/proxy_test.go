package assist

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"openreplay/backend/internal/config/api"
	"openreplay/backend/pkg/projects"
)

type testProjects struct {
	projects.Projects
	project *projects.Project
}

func (p testProjects) GetProject(uint32) (*projects.Project, error) {
	return p.project, nil
}

func TestGetLiveSessionUsesAuthoritativeProjectKey(t *testing.T) {
	const projectKey = "stage-project-key"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/assist-secret/sockets-live/"+projectKey+"/12345" {
			t.Errorf("unexpected Assist URL path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"sessionId":"12345","projectKey":""}}`))
	}))
	defer server.Close()

	proxy := &proxyImpl{
		cfg: &api.Config{
			AssistUrl:           server.URL + "/%s",
			AssistKey:           "assist-secret",
			AssistLiveSuffix:    "/sockets-live",
			AssistJwtSecret:     "test-signing-secret",
			AssistJwtAlgorithm:  "HS512",
			AssistJwtIssuer:     "openreplay-test",
			AssistJwtExpiration: int64(time.Minute.Seconds()),
		},
		projects: testProjects{project: &projects.Project{ProjectKey: projectKey}},
	}

	got, err := proxy.GetLiveSessionByID(2, 12345, "agent-1", "Agent", "agent@example.test", true, true, false)
	if err != nil {
		t.Fatalf("GetLiveSessionByID() error = %v", err)
	}
	data, ok := got.(map[string]interface{})
	if !ok {
		t.Fatalf("GetLiveSessionByID() returned %T, want map[string]interface{}", got)
	}
	if data["projectKey"] != projectKey {
		t.Errorf("projectKey = %v, want authoritative key %q", data["projectKey"], projectKey)
	}
	if data["agentToken"] == "" {
		t.Error("GetLiveSessionByID() returned no agent token")
	}
}

func TestGetLiveSessionsRequestParse(t *testing.T) {
	tests := []struct {
		name    string
		filters []interface{}
		want    map[string]interface{}
	}{
		{
			name: "frontend filter",
			filters: []interface{}{
				map[string]interface{}{"name": "userId", "operator": "is", "value": []interface{}{"u1"}},
			},
			want: map[string]interface{}{
				"userId": map[string]interface{}{"values": []interface{}{"u1"}, "operator": "is"},
			},
		},
		{
			name: "metadata filter uses source",
			filters: []interface{}{
				map[string]interface{}{"name": "metadata_1", "source": "plan", "operator": "is", "value": []interface{}{"pro"}},
			},
			want: map[string]interface{}{
				"plan": map[string]interface{}{"values": []interface{}{"pro"}, "operator": "is"},
			},
		},
		{
			name: "filter without name is skipped",
			filters: []interface{}{
				map[string]interface{}{"type": "userId", "operator": "is", "value": []interface{}{"u1"}},
			},
			want: map[string]interface{}{},
		},
		{
			name: "non-string name is skipped",
			filters: []interface{}{
				map[string]interface{}{"name": 42, "value": []interface{}{"u1"}},
			},
			want: map[string]interface{}{},
		},
		{
			name: "metadata filter without source is skipped",
			filters: []interface{}{
				map[string]interface{}{"name": "metadata_1", "value": []interface{}{"pro"}},
			},
			want: map[string]interface{}{},
		},
		{
			name:    "non-object filter is skipped",
			filters: []interface{}{"userId", nil},
			want:    map[string]interface{}{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &GetLiveSessionsRequest{Filters: tt.filters, Limit: 10, Page: 1, Sort: "timestamp", Order: "desc"}
			got := req.parse()
			if !reflect.DeepEqual(got.Filter, tt.want) {
				t.Errorf("parse().Filter = %v, want %v", got.Filter, tt.want)
			}
		})
	}
}
