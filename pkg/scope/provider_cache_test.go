/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

/*
Copyright 2026 Numspot.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package scope

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/gophercloud/utils/v2/openstack/clientconfig"
	"k8s.io/apimachinery/pkg/util/cache"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
)

const (
	cacheRegionA = "Paris"
	cacheRegionB = "Warsaw"
)

func TestNewCachedProviderScopeRegionIsolation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		regions []string
	}{
		{name: "Paris then Warsaw", regions: []string{cacheRegionA, cacheRegionA, cacheRegionB, cacheRegionB, cacheRegionA}},
		{name: "Warsaw then Paris", regions: []string{cacheRegionB, cacheRegionB, cacheRegionA, cacheRegionA, cacheRegionB}},
		{name: "cloud region first", regions: []string{"", cacheRegionA, cacheRegionB, "", cacheRegionB}},
		{name: "explicit region before cloud region", regions: []string{cacheRegionB, cacheRegionA, "", cacheRegionB, ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture := newScopeCacheFixture(t)
			clientCache := cache.NewLRUExpireCache(10)
			seen := map[string]Scope{}
			for _, region := range tc.regions {
				// Parse anew to exercise identical values with distinct AuthInfo pointers.
				cloud := fixture.cloud(t)
				effectiveRegion := region
				if effectiveRegion == "" {
					effectiveRegion = cloud.RegionName
				}
				scope, err := NewCachedProviderScope(clientCache, cloud, region, fixture.caCert, logr.Discard())
				if err != nil {
					t.Fatalf("create scope for region %q: %v", region, err)
				}
				assertScopeCacheRegion(t, scope, effectiveRegion)
				if previous, found := seen[effectiveRegion]; found {
					if scope != previous {
						t.Fatalf("identical effective region %q did not reuse cached scope", effectiveRegion)
					}
				} else {
					for otherRegion, previous := range seen {
						if scope == previous {
							t.Fatalf("region %q reused scope for %q", effectiveRegion, otherRegion)
						}
					}
					seen[effectiveRegion] = scope
				}
				fixture.assertCacheMisses(t, len(seen))
			}
		})
	}
}

func TestNewCachedProviderScopeCATrustIsolation(t *testing.T) {
	t.Parallel()
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse=%t", reverse), func(t *testing.T) {
			t.Parallel()
			fixture := newScopeCacheFixture(t)
			clientCache := cache.NewLRUExpireCache(10)
			bundles := [][]byte{fixture.caCert, append(append([]byte{}, fixture.caCert...), newScopeCacheCA(t)...)}
			if reverse {
				bundles[0], bundles[1] = bundles[1], bundles[0]
			}
			seen := map[int]Scope{}
			for _, index := range []int{0, 0, 1, 1, 0} {
				scope, err := NewCachedProviderScope(clientCache, fixture.cloud(t), cacheRegionA, bundles[index], logr.Discard())
				if err != nil {
					t.Fatalf("create scope for CA bundle %d: %v", index, err)
				}
				assertScopeCacheTrust(t, scope, bundles[index])
				if previous, found := seen[index]; found && scope != previous {
					t.Fatalf("identical CA bundle %d did not reuse cached scope", index)
				}
				if previous, found := seen[1-index]; found && scope == previous {
					t.Fatalf("different CA bundle reused cached scope")
				}
				seen[index] = scope
				fixture.assertCacheMisses(t, len(seen))
			}
		})
	}
}

func TestNewCachedProviderScopeDoesNotReuseTrustedScopeWithoutCA(t *testing.T) {
	t.Parallel()
	fixture := newScopeCacheFixture(t)
	clientCache := cache.NewLRUExpireCache(10)
	trusted, err := NewCachedProviderScope(clientCache, fixture.cloud(t), cacheRegionA, fixture.caCert, logr.Discard())
	if err != nil {
		t.Fatalf("create trusted scope: %v", err)
	}
	if scope, err := NewCachedProviderScope(clientCache, fixture.cloud(t), cacheRegionA, nil, logr.Discard()); err == nil || scope != nil {
		t.Fatal("scope without the required CA must fail TLS authentication, not reuse the trusted scope")
	}
	again, err := NewCachedProviderScope(clientCache, fixture.cloud(t), cacheRegionA, fixture.caCert, logr.Discard())
	if err != nil || again != trusted {
		t.Fatalf("failed authentication affected the cached trusted scope: %v", err)
	}
	fixture.assertCacheMisses(t, 1)
}

func TestNewClientScopeFromObjectCachedIdentityPrecedence(t *testing.T) {
	t.Parallel()
	fixture := newScopeCacheFixture(t)
	machineSecret := createTestSecret("machine-creds", map[string][]byte{CloudsSecretKey: fixture.cloudsYAML})
	clusterSecret := createTestSecret("cluster-creds", map[string][]byte{CloudsSecretKey: fixture.cloudsYAML, CASecretKey: fixture.caCert})
	ctrlClient := fake.NewClientBuilder().WithScheme(buildCoreScheme(t)).WithObjects(machineSecret, clusterSecret).Build()
	factory := NewFactory(10)
	cluster := &infrav1.OpenStackCluster{}
	cluster.Namespace = testNamespace
	cluster.Spec.IdentityRef = infrav1.OpenStackIdentityReference{Name: clusterSecret.Name, CloudName: testCloudName, Region: cacheRegionB}
	machine := &infrav1.OpenStackMachine{}
	machine.Namespace = testNamespace

	// A missing Machine identity uses the entire Cluster reference.
	clusterScope, err := factory.NewClientScopeFromObject(context.Background(), ctrlClient, nil, logr.Discard(), machine, cluster)
	if err != nil {
		t.Fatalf("create Cluster identity scope: %v", err)
	}
	assertScopeCacheRegion(t, clusterScope, cacheRegionB)

	// An explicit Machine identity with no region uses clouds.yaml, not the Cluster's region.
	// Its missing CA uses the default CA, not another identity's Secret.
	machine.Spec.IdentityRef = &infrav1.OpenStackIdentityReference{Name: machineSecret.Name, CloudName: testCloudName}
	machineScope, err := factory.NewClientScopeFromObject(context.Background(), ctrlClient, fixture.caCert, logr.Discard(), machine, cluster)
	if err != nil {
		t.Fatalf("create Machine identity scope: %v", err)
	}
	assertScopeCacheRegion(t, machineScope, cacheRegionA)
	if machineScope == clusterScope {
		t.Fatal("Machine's cloud region reused Cluster's explicit region scope")
	}

	// Do not fill missing trust from the second identity even when both scopes are warm.
	if scope, err := factory.NewClientScopeFromObject(context.Background(), ctrlClient, nil, logr.Discard(), machine, cluster); err == nil || scope != nil {
		t.Fatal("Machine identity without a trusted CA must not inherit Cluster credentials or cached trust")
	}
	fixture.assertCacheMisses(t, 2)
}

func TestNewClientScopeFromObjectCachedCASelection(t *testing.T) {
	t.Parallel()
	for _, secretCA := range []bool{false, true} {
		t.Run(fmt.Sprintf("SecretCA=%t", secretCA), func(t *testing.T) {
			t.Parallel()
			fixture := newScopeCacheFixture(t)
			secret := createTestSecret("creds", map[string][]byte{CloudsSecretKey: fixture.cloudsYAML})
			defaultCA := fixture.caCert
			if secretCA {
				secret.Data[CASecretKey] = fixture.caCert
				defaultCA = nil
			}
			ctrlClient := fake.NewClientBuilder().WithScheme(buildCoreScheme(t)).WithObjects(secret).Build()
			factory := NewFactory(10)
			cluster := &infrav1.OpenStackCluster{}
			cluster.Namespace = testNamespace
			cluster.Spec.IdentityRef = infrav1.OpenStackIdentityReference{Name: secret.Name, CloudName: testCloudName}
			first, err := factory.NewClientScopeFromObject(context.Background(), ctrlClient, defaultCA, logr.Discard(), cluster)
			if err != nil {
				t.Fatalf("create initial scope: %v", err)
			}

			rotatedCA := append(append([]byte{}, fixture.caCert...), newScopeCacheCA(t)...)
			if secretCA {
				secret.Data[CASecretKey] = rotatedCA
				if err := ctrlClient.Update(context.Background(), secret); err != nil {
					t.Fatalf("rotate Secret CA: %v", err)
				}
			} else {
				defaultCA = rotatedCA
			}
			rotated, err := factory.NewClientScopeFromObject(context.Background(), ctrlClient, defaultCA, logr.Discard(), cluster)
			if err != nil {
				t.Fatalf("create scope after CA rotation: %v", err)
			}
			if rotated == first {
				t.Fatal("CA rotation reused the previous scope")
			}
			assertScopeCacheTrust(t, rotated, rotatedCA)

			if secretCA {
				// A Secret CA takes precedence; changing an unused default must not miss the cache.
				defaultCA = fixture.caCert
			}
			again, err := factory.NewClientScopeFromObject(context.Background(), ctrlClient, defaultCA, logr.Discard(), cluster)
			if err != nil || again != rotated {
				t.Fatalf("identical effective CA did not reuse the rotated scope: %v", err)
			}
			fixture.assertCacheMisses(t, 2)
		})
	}
}

type scopeCacheFixture struct {
	cloudsYAML    []byte
	caCert        []byte
	authRequests  atomic.Int32
	tokenRequests atomic.Int32
}

// newScopeCacheFixture exercises the native authentication, token expiry and regional
// endpoint-selection paths without contacting OpenStack or depending on host trust.
func newScopeCacheFixture(t *testing.T) *scopeCacheFixture {
	t.Helper()
	fixture := &scopeCacheFixture{}
	mux := http.NewServeMux()
	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)
	fixture.caCert = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	fixture.cloudsYAML = []byte(strings.ReplaceAll(strings.ReplaceAll(string(testCloudsYAML), "https://keystone.example.com/", server.URL+"/v3/"), testRegion, cacheRegionA))
	tokenBody := fmt.Sprintf(`{"token":{
		"expires_at":%q,"project":{"id":"cache-test-project"},
		"catalog":[{"type":"network","name":"neutron","endpoints":[
			{"interface":"public","region":%q,"url":%q},
			{"interface":"public","region":%q,"url":%q}
		]}]
	}}`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339), cacheRegionA, server.URL+"/"+cacheRegionA, cacheRegionB, server.URL+"/"+cacheRegionB)
	mux.HandleFunc("/v3/auth/tokens", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodPost:
			fixture.authRequests.Add(1)
			w.Header().Set("X-Subject-Token", "cache-test-token")
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			fixture.tokenRequests.Add(1)
		default:
			t.Errorf("unexpected identity method %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if _, err := fmt.Fprint(w, tokenBody); err != nil {
			t.Errorf("write identity response: %v", err)
		}
	})
	for _, region := range []string{cacheRegionA, cacheRegionB} {
		mux.HandleFunc("/"+region+"/", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if _, err := fmt.Fprint(w, `{"versions":[{"id":"v2.0","status":"CURRENT"}]}`); err != nil {
				t.Errorf("write network discovery response: %v", err)
			}
		})
		mux.HandleFunc("/"+region+"/v2.0/networks/network", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("unexpected networking method %s", r.Method)
			}
			w.Header().Set("Content-Type", "application/json")
			if _, err := fmt.Fprintf(w, `{"network":{"id":"network","name":%q}}`, region); err != nil {
				t.Errorf("write network response: %v", err)
			}
		})
	}
	return fixture
}

func (f *scopeCacheFixture) cloud(t *testing.T) clientconfig.Cloud {
	t.Helper()
	var clouds clientconfig.Clouds
	if err := yaml.Unmarshal(f.cloudsYAML, &clouds); err != nil {
		t.Fatalf("parse test clouds.yaml: %v", err)
	}
	return clouds.Clouds[testCloudName]
}

func (f *scopeCacheFixture) assertCacheMisses(t *testing.T, want int) {
	t.Helper()
	if got := int(f.authRequests.Load()); got != want {
		t.Fatalf("authentication requests = %d, want %d cache misses", got, want)
	}
	if got := int(f.tokenRequests.Load()); got != want {
		t.Fatalf("token expiry requests = %d, want %d cache misses", got, want)
	}
}

func assertScopeCacheRegion(t *testing.T, scope Scope, want string) {
	t.Helper()
	networkClient, err := scope.NewNetworkClient()
	if err != nil {
		t.Fatalf("create networking client: %v", err)
	}
	network, err := networkClient.GetNetwork("network")
	if err != nil {
		t.Fatalf("get network from selected region: %v", err)
	}
	if network.Name != want {
		t.Fatalf("networking client selected region %q, want %q", network.Name, want)
	}
	if scope.ProjectID() != "cache-test-project" {
		t.Fatal("scope did not preserve authenticated project")
	}
}

func assertScopeCacheTrust(t *testing.T, scope Scope, caCert []byte) {
	t.Helper()
	provider, ok := scope.(*providerScope)
	if !ok {
		t.Fatalf("unexpected scope type %T", scope)
	}
	transport, ok := provider.providerClient.HTTPClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("unexpected provider transport type %T", provider.providerClient.HTTPClient.Transport)
	}
	want := x509.NewCertPool()
	if !want.AppendCertsFromPEM(caCert) {
		t.Fatal("test CA bundle has no certificates")
	}
	if !transport.TLSClientConfig.RootCAs.Equal(want) {
		t.Fatal("scope's TLS transport does not use the requested CA trust")
	}
}

func newScopeCacheCA(t *testing.T) []byte {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate test CA key: %v", err)
	}
	certificate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, certificate, certificate, publicKey, privateKey)
	if err != nil {
		t.Fatalf("generate test CA certificate: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
