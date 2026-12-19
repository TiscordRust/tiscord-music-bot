use std::net::IpAddr;

/// Returns true if `ip` is globally routable (blocks loopback, private, link-local,
/// multicast, unspecified, documentation, and IPv4-mapped private IPv6 addresses).
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            if v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_unspecified()
                || v4.is_multicast()
            {
                return false;
            }
            // CGNAT 100.64.0.0/10, benchmark 198.18.0.0/15, 0.0.0.0/8, reserved 240.0.0.0/4
            if (o[0] == 100 && (64..=127).contains(&o[1]))
                || (o[0] == 198 && (18..=19).contains(&o[1]))
                || o[0] == 0
                || o[0] >= 240
            {
                return false;
            }
            true
        }
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_public_ip(IpAddr::V4(mapped));
            }
            let s = v6.segments();
            if v6.is_loopback() || v6.is_unspecified() || v6.is_multicast() {
                return false;
            }
            // Unique local fc00::/7, link-local fe80::/10, doc 2001:db8::/32
            if (s[0] & 0xfe00) == 0xfc00
                || (s[0] & 0xffc0) == 0xfe80
                || (s[0] == 0x2001 && s[1] == 0x0db8)
            {
                return false;
            }
            true
        }
    }
}
