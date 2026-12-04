package network_test

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/network/portmappingtest"
)

const fakeIGDDeviceXML = `<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion><major>1</major><minor>0</minor></specVersion>
  <device>
    <deviceType>urn:schemas-upnp-org:device:InternetGatewayDevice:2</deviceType>
    <friendlyName>Fake IGD</friendlyName>
    <manufacturer>PeerPolis Tests</manufacturer>
    <modelName>FakeRouter</modelName>
    <UDN>uuid:fake-igd-0001</UDN>
    <serviceList>
      <service>
        <serviceType>urn:schemas-upnp-org:service:WANIPConnection:2</serviceType>
        <serviceId>urn:upnp-org:serviceId:WANIPConn1</serviceId>
        <SCPDURL>/scpd.xml</SCPDURL>
        <controlURL>/control</controlURL>
        <eventSubURL>/event</eventSubURL>
      </service>
    </serviceList>
  </device>
</root>`

type fakeIGDRouter struct {
	mu sync.Mutex

	externalIP    string
	lease         uint32
	permanentOnly bool
	entry         *fakeIGDEntry
	adds          []fakeIGDEntry
	deletes       int
}

// decodeSOAPArgs extracts action arguments from a SOAP envelope.
func decodeSOAPArgs(body []byte, out any) error {
	var envelope struct {
		Body struct {
			Inner []byte `xml:",innerxml"`
		} `xml:"Body"`
	}
	if err := xml.Unmarshal(body, &envelope); err != nil {
		return err
	}
	return xml.Unmarshal(envelope.Body.Inner, out)
}

type fakeIGDEntry struct {
	externalPort   uint16
	internalPort   uint16
	internalClient string
	protocol       string
	lease          uint32
}

func newFakeIGDRouter() *fakeIGDRouter {
	return &fakeIGDRouter{externalIP: "203.0.113.7", lease: 60}
}

func (r *fakeIGDRouter) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/rootDesc.xml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/xml")
		_, _ = io.WriteString(w, fakeIGDDeviceXML)
	})
	mux.HandleFunc("/scpd.xml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/xml")
		_, _ = io.WriteString(w, `<?xml version="1.0"?><scpd xmlns="urn:schemas-upnp-org:service-1-0"><specVersion><major>1</major><minor>0</minor></specVersion></scpd>`)
	})
	mux.HandleFunc("/control", r.handleSOAP)
	return mux
}

func (r *fakeIGDRouter) handleSOAP(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(req.Body, 1<<20))
	action := soapAction(req.Header.Get("SOAPACTION"))
	r.mu.Lock()
	defer r.mu.Unlock()
	switch action {
	case "GetExternalIPAddress":
		r.writeSOAP(w, "GetExternalIPAddress", fmt.Sprintf("<NewExternalIPAddress>%s</NewExternalIPAddress>", r.externalIP))
	case "AddPortMapping":
		var in struct {
			ExternalPort   uint16 `xml:"NewExternalPort"`
			Protocol       string `xml:"NewProtocol"`
			InternalPort   uint16 `xml:"NewInternalPort"`
			InternalClient string `xml:"NewInternalClient"`
			Lease          uint32 `xml:"NewLeaseDuration"`
		}
		if err := decodeSOAPArgs(body, &in); err != nil {
			r.fault(w, 402, "InvalidArgs")
			return
		}
		if r.permanentOnly && in.Lease != 0 {
			r.fault(w, 725, "OnlyPermanentLeasesSupported")
			return
		}
		if r.entry != nil && r.entry.externalPort == in.ExternalPort && r.entry.internalClient != in.InternalClient {
			r.fault(w, 718, "ConflictInMappingEntry")
			return
		}
		lease := r.lease
		if r.permanentOnly {
			lease = 0
		}
		entry := fakeIGDEntry{
			externalPort: in.ExternalPort, internalPort: in.InternalPort,
			internalClient: in.InternalClient, protocol: in.Protocol, lease: lease,
		}
		r.entry = &entry
		r.adds = append(r.adds, entry)
		r.writeSOAP(w, "AddPortMapping", "")
	case "GetSpecificPortMappingEntry":
		var in struct {
			ExternalPort uint16 `xml:"NewExternalPort"`
			Protocol     string `xml:"NewProtocol"`
		}
		if err := decodeSOAPArgs(body, &in); err != nil {
			r.fault(w, 402, "InvalidArgs")
			return
		}
		if r.entry == nil || r.entry.externalPort != in.ExternalPort {
			r.fault(w, 714, "NoSuchEntryInArray")
			return
		}
		r.writeSOAP(w, "GetSpecificPortMappingEntry", fmt.Sprintf(
			"<NewInternalPort>%d</NewInternalPort><NewInternalClient>%s</NewInternalClient><NewEnabled>1</NewEnabled><NewPortMappingDescription>PeerPolis</NewPortMappingDescription><NewLeaseDuration>%d</NewLeaseDuration>",
			r.entry.internalPort, r.entry.internalClient, r.entry.lease))
	case "DeletePortMapping":
		var in struct {
			ExternalPort uint16 `xml:"NewExternalPort"`
			Protocol     string `xml:"NewProtocol"`
		}
		if err := decodeSOAPArgs(body, &in); err != nil {
			r.fault(w, 402, "InvalidArgs")
			return
		}
		if r.entry == nil || r.entry.externalPort != in.ExternalPort {
			r.fault(w, 714, "NoSuchEntryInArray")
			return
		}
		r.entry = nil
		r.deletes++
		r.writeSOAP(w, "DeletePortMapping", "")
	default:
		r.fault(w, 501, "ActionFailed")
	}
}

func (r *fakeIGDRouter) writeSOAP(w http.ResponseWriter, action, inner string) {
	w.Header().Set("Content-Type", "text/xml")
	fmt.Fprintf(w, `<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><u:%sResponse xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:2">%s</u:%sResponse></s:Body></s:Envelope>`, action, inner, action)
}

func (r *fakeIGDRouter) fault(w http.ResponseWriter, code int, description string) {
	w.Header().Set("Content-Type", "text/xml")
	w.WriteHeader(http.StatusInternalServerError)
	fmt.Fprintf(w, `<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><s:Fault><faultcode>s:Client</faultcode><faultstring>UPnPError</faultstring><detail><UPnPError xmlns="urn:schemas-upnp-org:control-1-0"><errorCode>%d</errorCode><errorDescription>%s</errorDescription></UPnPError></detail></s:Fault></s:Body></s:Envelope>`, code, description)
}

func soapAction(header string) string {
	header = strings.Trim(header, `"`)
	if idx := strings.LastIndex(header, "#"); idx >= 0 {
		return header[idx+1:]
	}
	return header
}

type staticIGDEnumerator struct {
	url *url.URL
}

func (e staticIGDEnumerator) Enumerate(context.Context) ([]ppnet.IGDDevice, error) {
	return []ppnet.IGDDevice{{DescriptionURL: e.url, LocalIP: netip.MustParseAddr("192.0.2.10")}}, nil
}

func startFakeIGDGateway(t *testing.T, router *fakeIGDRouter) ppnet.Gateway {
	t.Helper()
	srv := httptest.NewServer(router.handler())
	t.Cleanup(srv.Close)
	descURL, err := url.Parse(srv.URL + "/rootDesc.xml")
	if err != nil {
		t.Fatalf("parse description URL: %v", err)
	}
	disc := ppnet.NewUPnPDiscoverer(staticIGDEnumerator{url: descURL}, portmappingtest.StaticRoute("192.0.2.1", "192.0.2.10"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gw, err := disc.Discover(ctx)
	if err != nil {
		t.Fatalf("UPnP Discover: %v", err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	return gw
}

func TestUPnPGatewayFakeDevice(t *testing.T) {
	router := newFakeIGDRouter()
	gw := startFakeIGDGateway(t, router)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if gw.Protocol() != ppnet.PortMappingProtocolUPnP {
		t.Fatalf("protocol = %s", gw.Protocol())
	}
	ip, err := gw.ExternalIP(ctx)
	if err != nil || ip.String() != "203.0.113.7" {
		t.Fatalf("ExternalIP = %s, %v", ip, err)
	}

	added, err := gw.AddMapping(ctx, ppnet.AddMappingRequest{
		Transport:             ppnet.MappingTransportTCP,
		InternalIP:            netip.MustParseAddr("192.0.2.10"),
		InternalPort:          4001,
		PreferredExternalPort: 4001,
		Lease:                 time.Hour,
	})
	if err != nil {
		t.Fatalf("AddMapping: %v", err)
	}
	if added.ExternalPort != 4001 {
		t.Fatalf("external port = %d", added.ExternalPort)
	}
	if added.Lease != 60*time.Second {
		t.Fatalf("gateway-reported lease = %v, want 60s", added.Lease)
	}

	owned, err := gw.VerifyMapping(ctx, ppnet.DeleteMappingRequest{Transport: ppnet.MappingTransportTCP, InternalPort: 4001, ExternalPort: 4001})
	if err != nil || !owned {
		t.Fatalf("VerifyMapping = %v, %v", owned, err)
	}
	if err := gw.DeleteMapping(ctx, ppnet.DeleteMappingRequest{Transport: ppnet.MappingTransportTCP, InternalIP: netip.MustParseAddr("192.0.2.10"), InternalPort: 4001, ExternalPort: 4001}); err != nil {
		t.Fatalf("DeleteMapping: %v", err)
	}
	owned, err = gw.VerifyMapping(ctx, ppnet.DeleteMappingRequest{Transport: ppnet.MappingTransportTCP, ExternalPort: 4001})
	if err != nil || owned {
		t.Fatalf("VerifyMapping after delete = %v, %v", owned, err)
	}
}

func TestUPnPGatewayPermanentLease(t *testing.T) {
	router := newFakeIGDRouter()
	router.permanentOnly = true
	gw := startFakeIGDGateway(t, router)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	added, err := gw.AddMapping(ctx, ppnet.AddMappingRequest{
		Transport:             ppnet.MappingTransportTCP,
		InternalIP:            netip.MustParseAddr("192.0.2.10"),
		InternalPort:          4001,
		PreferredExternalPort: 4001,
		Lease:                 time.Hour,
	})
	if err != nil {
		t.Fatalf("AddMapping(permanent): %v", err)
	}
	if added.Lease != 0 {
		t.Fatalf("permanent lease = %v, want 0", added.Lease)
	}
	router.mu.Lock()
	defer router.mu.Unlock()
	if len(router.adds) != 1 || router.adds[0].lease != 0 {
		t.Fatalf("router adds = %+v, want one permanent mapping", router.adds)
	}
}

func TestUPnPGatewayConflictDoesNotOverwrite(t *testing.T) {
	router := newFakeIGDRouter()
	router.entry = &fakeIGDEntry{
		externalPort: 4002, internalPort: 4002, internalClient: "192.0.2.99",
		protocol: "TCP", lease: 3600,
	}
	gw := startFakeIGDGateway(t, router)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := gw.AddMapping(ctx, ppnet.AddMappingRequest{
		Transport:             ppnet.MappingTransportTCP,
		InternalIP:            netip.MustParseAddr("192.0.2.10"),
		InternalPort:          4002,
		PreferredExternalPort: 4002,
		Lease:                 time.Hour,
	})
	if !errors.Is(err, ppnet.ErrPortConflict) {
		t.Fatalf("AddMapping conflict error = %v, want ErrPortConflict", err)
	}
	router.mu.Lock()
	defer router.mu.Unlock()
	if router.entry == nil || router.entry.internalClient != "192.0.2.99" {
		t.Fatalf("foreign mapping was overwritten: %+v", router.entry)
	}
}

func TestUPnPDiscovererNoIGD(t *testing.T) {
	disc := ppnet.NewUPnPDiscoverer(staticIGDEnumerator{url: nil}, portmappingtest.StaticRoute("192.0.2.1", "192.0.2.10"))
	if _, err := disc.Discover(context.Background()); !errors.Is(err, ppnet.ErrNoGateway) {
		t.Fatalf("Discover error = %v, want ErrNoGateway", err)
	}
}
