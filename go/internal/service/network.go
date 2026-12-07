package service

import (
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/netip"
	"slices"
	"strings"

	"github.com/rcarmo/guerite/go/internal/docker"
)

func endpoint(o docker.Object) docker.Object {
	out := docker.Object{}
	if aliases := o.Strings("Aliases"); len(aliases) > 0 {
		out["Aliases"] = aliases
	}
	if opts := o.Object("DriverOpts"); len(opts) > 0 {
		out["DriverOpts"] = opts
	}
	if mac := o.String("MacAddress"); mac != "" {
		out["MacAddress"] = mac
	}
	ipam := docker.Object{}
	for _, key := range []string{"IPv4Address", "IPv6Address"} {
		if value := o.Object("IPAMConfig").String(key); value != "" {
			ipam[key] = value
		}
	}
	if ips := o.Object("IPAMConfig")["LinkLocalIPs"]; ips != nil {
		ipam["LinkLocalIPs"] = ips
	}
	if len(ipam) > 0 {
		out["IPAMConfig"] = ipam
	}
	links := map[string]string{}
	for name, alias := range o.Object("Links") {
		if value, ok := alias.(string); ok {
			links[name] = value
		}
	}
	for _, link := range o.Strings("Links") {
		name, alias, found := strings.Cut(link, ":")
		if !found {
			alias = name
		}
		links[name] = alias
	}
	if len(links) > 0 {
		items := make([]string, 0, len(links))
		for _, name := range keys(links) {
			items = append(items, name+":"+links[name])
		}
		out["Links"] = items
	}
	return out
}

// A replacement carries endpoint settings in ContainerCreate. The Engine joins
// those networks on start, after the original has released any static IPs.
// Calling NetworkConnect again is unnecessary and can overwrite an endpoint.
type networkPlan struct {
	endpoints    docker.Object
	ids          map[string]string
	isolatedMode string
}

func planNetworks(data docker.Object, apiMinor int) (networkPlan, error) {
	host := data.Object("HostConfig")
	mode := host.String("NetworkMode")
	if raw := host["NetworkMode"]; raw != nil {
		if _, ok := raw.(string); !ok {
			return networkPlan{}, fmt.Errorf("invalid Docker HostConfig.NetworkMode")
		}
	}
	if mode == "host" || mode == "none" || strings.HasPrefix(mode, "container:") {
		return networkPlan{isolatedMode: mode}, nil
	}
	settings := data.Object("NetworkSettings")
	if data["NetworkSettings"] != nil && settings == nil {
		return networkPlan{}, fmt.Errorf("invalid Docker NetworkSettings")
	}
	networks := settings.Object("Networks")
	if settings["Networks"] != nil && networks == nil {
		return networkPlan{}, fmt.Errorf("invalid Docker NetworkSettings.Networks")
	}
	if len(networks) > 1 && apiMinor < 44 {
		return networkPlan{}, fmt.Errorf("preserving multiple networks requires Docker API 1.44")
	}
	p := networkPlan{endpoints: docker.Object{}, ids: map[string]string{}}
	for _, name := range keys(networks) {
		observed := docker.AsObject(networks[name])
		if name == "" || observed == nil {
			return networkPlan{}, fmt.Errorf("invalid Docker network endpoint %q", name)
		}
		if observed["Aliases"] != nil && !stringList(observed["Aliases"]) {
			return networkPlan{}, fmt.Errorf("network %q has malformed Aliases", name)
		}
		if raw := observed["DriverOpts"]; raw != nil {
			values := docker.AsObject(raw)
			if values == nil {
				return networkPlan{}, fmt.Errorf("network %q has malformed DriverOpts", name)
			}
			for _, value := range values {
				if _, ok := value.(string); !ok {
					return networkPlan{}, fmt.Errorf("network %q has malformed DriverOpts", name)
				}
			}
		}
		if raw := observed["Links"]; raw != nil && raw != false {
			if values := docker.AsObject(raw); values != nil {
				for _, value := range values {
					if _, ok := value.(string); !ok {
						return networkPlan{}, fmt.Errorf("network %q has malformed Links", name)
					}
				}
			} else if !stringList(raw) {
				return networkPlan{}, fmt.Errorf("network %q has malformed Links", name)
			}
		}
		request := endpoint(observed)
		ipam := observed.Object("IPAMConfig")
		if observed["IPAMConfig"] != nil && ipam == nil {
			return networkPlan{}, fmt.Errorf("network %q has malformed IPAM settings", name)
		}
		if ips := ipam["LinkLocalIPs"]; ips != nil && !stringList(ips) {
			return networkPlan{}, fmt.Errorf("network %q has malformed LinkLocalIPs", name)
		}
		for _, field := range []string{"IPv4Address", "IPv6Address"} {
			if ipam[field] == nil {
				continue
			}
			text, ok := ipam[field].(string)
			if ok && text == "" {
				continue
			}
			addr, err := netip.ParseAddr(text)
			if !ok || err != nil || addr.Zone() != "" || addr.Is4() != (field == "IPv4Address") {
				return networkPlan{}, fmt.Errorf("network %q has invalid %s", name, field)
			}
		}
		if observed["MacAddress"] != nil {
			mac, ok := observed["MacAddress"].(string)
			if !ok {
				return networkPlan{}, fmt.Errorf("network %q has malformed MAC", name)
			}
			if mac != "" {
				parsed, err := net.ParseMAC(mac)
				if err != nil || len(parsed) != 6 {
					return networkPlan{}, fmt.Errorf("network %q has invalid MAC", name)
				}
				if apiMinor < 25 {
					return networkPlan{}, fmt.Errorf("preserving MAC for %q requires Docker API 1.25", name)
				}
				request["MacAddress"] = parsed.String()
			}
		}
		if len(observed.Object("DriverOpts")) > 0 && apiMinor < 32 {
			return networkPlan{}, fmt.Errorf("preserving driver options for %q requires Docker API 1.32", name)
		}
		priority, exists := observed["GwPriority"]
		if !exists {
			priority = observed["GatewayPriority"]
		}
		if priority != nil {
			value, ok := priorityValue(priority)
			if !ok {
				return networkPlan{}, fmt.Errorf("network %q has invalid gateway priority", name)
			}
			if value != 0 && apiMinor < 48 {
				return networkPlan{}, fmt.Errorf("preserving gateway priority for %q requires Docker API 1.48", name)
			}
			if apiMinor >= 48 {
				request["GwPriority"] = value
			}
		}
		p.endpoints[name] = request
		p.ids[name] = observed.String("NetworkID")
	}
	return p, nil
}

func priorityValue(raw any) (int64, bool) {
	switch value := raw.(type) {
	case int64:
		return value, true
	case json.Number:
		n, err := value.Int64()
		return n, err == nil
	case float64:
		if value >= math.MinInt64 && value < math.MaxInt64 && math.Trunc(value) == value {
			return int64(value), true
		}
	}
	return 0, false
}

func (p networkPlan) verify(data docker.Object) error {
	if p.isolatedMode != "" {
		if data.Object("HostConfig").String("NetworkMode") != p.isolatedMode {
			return fmt.Errorf("replacement changed Docker network mode %q", p.isolatedMode)
		}
		return nil
	}
	if len(p.endpoints) == 0 {
		return nil
	}
	actual := data.Object("NetworkSettings").Object("Networks")
	if len(actual) != len(p.endpoints) {
		return fmt.Errorf("replacement did not join the expected number of networks")
	}
	for _, name := range keys(p.endpoints) {
		live := actual.Object(name)
		if live == nil || p.ids[name] != "" && live.String("NetworkID") != p.ids[name] {
			return fmt.Errorf("replacement did not join expected network %q", name)
		}
		want := p.endpoints.Object(name)
		if mac := want.String("MacAddress"); mac != "" {
			observed, err := net.ParseMAC(live.String("MacAddress"))
			if err != nil || observed.String() != mac {
				return fmt.Errorf("replacement MAC does not match on %q", name)
			}
		}
		for _, pair := range [][2]string{{"IPv4Address", "IPAddress"}, {"IPv6Address", "GlobalIPv6Address"}} {
			if text := want.Object("IPAMConfig").String(pair[0]); text != "" {
				expected, _ := netip.ParseAddr(text)
				observed, err := netip.ParseAddr(live.String(pair[1]))
				if err != nil || observed != expected {
					return fmt.Errorf("replacement static %s does not match on %q", pair[0], name)
				}
			}
		}
		if priority, ok := priorityValue(want["GwPriority"]); ok {
			raw := live["GwPriority"]
			value, valid := priorityValue(raw)
			if raw == nil { // An omitted priority has Docker's default value of zero.
				valid = true
			}
			if !valid || priority != value {
				return fmt.Errorf("replacement gateway priority does not match on %q", name)
			}
		}
		aliases, _ := want["Aliases"].([]string)
		for _, alias := range aliases {
			if !slices.Contains(live.Strings("Aliases"), alias) {
				return fmt.Errorf("replacement is missing a requested alias on %q", name)
			}
		}
	}
	return nil
}

func stringList(raw any) bool {
	values, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, value := range values {
		if _, ok := value.(string); !ok {
			return false
		}
	}
	return true
}
