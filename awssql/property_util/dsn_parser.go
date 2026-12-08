/*
  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

  Licensed under the Apache License, Version 2.0 (the "License").
  You may not use this file except in compliance with the License.
  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

package property_util

import (
	"errors"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/error_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/host_info_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"
)

const (
	PGX_DRIVER_PROTOCOL   = "postgresql"
	MYSQL_DRIVER_PROTOCOL = "mysql"
	NET_PROP_KEY          = "net"
)

var (
	// Accepted PGX DSN patterns, among others:
	//
	//	host=pg.example.com port=5432 dbname=mydb user=jack password=secret
	//	host=pg.example.com sslmode=verify-ca sslrootcert=/tmp/root.pem
	//	host=host1,host2 port=5432,5433 dbname=mydb
	//	host=/var/run/postgresql dbname=mydb
	//	host=pg.example.com password='my secret' dbname=mydb
	//	host=pg.example.com connect_timeout=10 monitoring-connect_timeout=5
	//	host = pg.example.com dbname = mydb
	//	dbname=mydb
	pgxKeyValueDsnPattern = regexp.MustCompile(`^\s*[a-zA-Z0-9_.-]+\s*=`)

	// Accepted MySQL DSN patterns, among others:
	//
	//	user:password@tcp(localhost:5555)/mydb?tls=skip-verify&autocommit=true
	//	user:password@tcp(mydb.cluster-abc.us-east-2.rds.amazonaws.com:3306)/mydb
	//	user:pa ss@tcp(localhost:3306)/mydb
	//	user@unix(/tmp/mysql.sock)/mydb?loc=Local
	//	user:password@tcp([de:ad:be:ef::ca:fe]:80)/mydb?timeout=90s
	//	user:password@tcp/mydb
	//	user:password@/mydb
	//	user:p@ss@tcp(localhost:3306)/mydb
	//	/mydb
	//	/
)

func GetHostsFromDsn(dsn string, isSingleWriterDsn bool) (hostInfoList []*host_info_util.HostInfo, err error) {
	// check if valid dsn... if not return empty hostlist
	properties, err := ParseDsn(dsn)
	if err != nil {
		return hostInfoList, err
	}
	return GetHostsFromProps(properties, isSingleWriterDsn)
}

func GetHostsFromProps(properties *utils.RWMap[string, string], isSingleWriterDsn bool) (hostInfoList []*host_info_util.HostInfo, err error) {
	hostVal, _ := properties.Get(HOST.Name)
	portVal, _ := properties.Get(PORT.Name)
	hostStringList := strings.Split(hostVal, ",")
	portStringList := strings.Split(portVal, ",")
	port := host_info_util.HOST_NO_PORT
	if len(portStringList) > 1 {
		return hostInfoList, error_util.NewDsnParsingError(
			error_util.GetMessage("DsnParser.unableToMatchPortsToHosts"))
	} else if len(portStringList) == 1 {
		portString := portStringList[0]
		if portString != "" {
			port, err = strconv.Atoi(portString)
			if err != nil {
				port = host_info_util.HOST_NO_PORT
			}
		}
	}

	for i, hostString := range hostStringList {
		var hostRole host_info_util.HostRole
		if isSingleWriterDsn {
			hostRole = host_info_util.READER
			if i == 0 {
				hostRole = host_info_util.WRITER
			}
		} else {
			urlType := utils.IdentifyRdsUrlType(hostString)
			if urlType == utils.RDS_READER_CLUSTER {
				hostRole = host_info_util.READER
			} else {
				hostRole = host_info_util.WRITER
			}
		}

		builder := host_info_util.NewHostInfoBuilder()
		builder.SetHost(hostString).SetPort(port).SetRole(hostRole)
		hostInfo, err := builder.Build()
		if err != nil {
			return hostInfoList, err
		}
		hostInfoList = append(hostInfoList, hostInfo)
	}
	return
}

func ParseHostPortPair(instanceClusterTemplate string, defaultPort int) (*host_info_util.HostInfo, error) {
	hostPortPair := strings.Split(instanceClusterTemplate, ":")

	host := hostPortPair[0]
	urlType := utils.IdentifyRdsUrlType(host)

	port := defaultPort
	var err error

	if len(hostPortPair) >= 2 {
		port, err = strconv.Atoi(hostPortPair[1])
		if err != nil {
			return nil, err
		}
	}

	hostRole := host_info_util.WRITER

	if urlType == utils.RDS_READER_CLUSTER {
		hostRole = host_info_util.READER
	}

	builder := host_info_util.NewHostInfoBuilder()
	builder.SetHost(host).SetPort(port).SetRole(hostRole)
	return builder.Build()
}

func ParseDatabaseFromDsn(dsn string) (string, error) {
	props, err := ParseDsn(dsn)
	if err == nil {
		return DATABASE.Get(props), nil
	}
	return "", err
}

func ParseUserFromDsn(dsn string) (string, error) {
	props, err := ParseDsn(dsn)
	if err == nil {
		return USER.Get(props), nil
	}
	return "", err
}

func ParsePasswordFromDsn(dsn string) (string, error) {
	props, err := ParseDsn(dsn)
	if err == nil {
		return PASSWORD.Get(props), nil
	}
	return "", err
}

func GetProtocol(dsn string) (string, error) {
	if isDsnPgxUrl(dsn) {
		return PGX_DRIVER_PROTOCOL, nil
	}

	if isDsnMySql(dsn) {
		return MYSQL_DRIVER_PROTOCOL, nil
	}

	if isDsnPgxKeyValueString(dsn) {
		return PGX_DRIVER_PROTOCOL, nil
	}

	return "", error_util.NewDsnParsingError(
		error_util.GetMessage("DsnParser.unableToDetermineProtocol", MaskSensitiveInfoFromDsn(dsn)))
}

func ParseDsn(dsn string) (*utils.RWMap[string, string], error) {
	connStringSettings := utils.NewRWMap[string, string]()
	var err error
	if isDsnPgxUrl(dsn) {
		connStringSettings, err = parsePgxURLSettings(dsn)
		if err != nil {
			return nil, err
		}
		return connStringSettings, nil
	}

	if isDsnMySql(dsn) {
		connStringSettings, err = parseMySqlDsn(dsn)
		if err != nil {
			return nil, err
		}
		return connStringSettings, nil
	}

	if isDsnPgxKeyValueString(dsn) {
		connStringSettings, err = parsePgxKeywordValueSettings(dsn)
		if err != nil {
			return nil, err
		}
		return connStringSettings, nil
	}

	return nil, error_util.NewDsnParsingError(
		error_util.GetMessage("DsnParser.unableToDetermineProtocol", MaskSensitiveInfoFromDsn(dsn)))
}

func isDsnPgxUrl(dsn string) bool {
	return strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://")
}

func isDsnPgxKeyValueString(dsn string) bool {
	return pgxKeyValueDsnPattern.MatchString(dsn)
}

func isDsnMySql(dsn string) bool {
	if isDsnPgxUrl(dsn) || isDsnPgxKeyValueString(dsn) {
		return false
	}
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return true
	}
	// Same structural rule as go-sql-driver/mysql: a slash separates the database name.
	return strings.Contains(dsn, "/")
}

func parsePgxURLSettings(connString string) (*utils.RWMap[string, string], error) {
	properties := utils.NewRWMap[string, string]()
	connString = strings.TrimSpace(connString)

	parsedURL, err := url.Parse(connString)
	if err != nil {
		if urlErr := new(url.Error); errors.As(err, &urlErr) {
			return nil, urlErr.Err
		}
		return nil, err
	}

	if parsedURL.User != nil {
		properties.Put(USER.Name, parsedURL.User.Username())
		if password, present := parsedURL.User.Password(); present {
			properties.Put(PASSWORD.Name, password)
		}
	}

	// Handle multiple host:port's in url.Host by splitting them into host,host,host and port,port,port.
	var hosts []string
	var ports []string
	for _, host := range strings.Split(parsedURL.Host, ",") {
		if host == "" {
			continue
		}
		if isIPOnly(host) {
			hosts = append(hosts, strings.Trim(host, "[]"))
			continue
		}
		h, p, err := net.SplitHostPort(host)
		if err != nil {
			return nil, error_util.NewDsnParsingError(error_util.GetMessage("DsnParser.failedToSplitHostPort", host, err))
		}
		if h != "" {
			hosts = append(hosts, h)
		}
		if p != "" {
			ports = append(ports, p)
		}
	}
	if len(hosts) > 0 {
		properties.Put(HOST.Name, strings.Join(hosts, ","))
	}
	if len(ports) > 0 {
		properties.Put(PORT.Name, strings.Join(ports, ","))
	}

	database := strings.TrimLeft(parsedURL.Path, "/")
	if database != "" {
		properties.Put(DATABASE.Name, database)
	}

	nameMap := map[string]string{
		"dbname": "database",
	}

	for k, v := range parsedURL.Query() {
		if k2, present := nameMap[k]; present {
			k = k2
		}

		properties.Put(k, v[0])
	}

	properties.Put(DRIVER_PROTOCOL.Name, PGX_DRIVER_PROTOCOL)
	return properties, nil
}

func isIPOnly(host string) bool {
	return net.ParseIP(strings.Trim(host, "[]")) != nil || !strings.Contains(host, ":")
}

var asciiSpace = [256]uint8{'\t': 1, '\n': 1, '\v': 1, '\f': 1, '\r': 1, ' ': 1}

func parsePgxKeywordValueSettings(dsn string) (*utils.RWMap[string, string], error) {
	properties := utils.NewRWMap[string, string]()

	nameMap := map[string]string{
		"dbname": "database",
	}

	for len(dsn) > 0 {
		var key, val string
		eqIdx := strings.IndexRune(dsn, '=')
		if eqIdx < 0 {
			return nil, error_util.NewDsnParsingError(
				error_util.GetMessage("DsnParser.invalidKeyValue", MaskSensitiveInfoFromDsn(dsn)))
		}

		key = strings.Trim(dsn[:eqIdx], " \t\n\r\v\f")
		dsn = strings.TrimLeft(dsn[eqIdx+1:], " \t\n\r\v\f")
		if len(dsn) == 0 {
			// do nothing
		} else if dsn[0] != '\'' {
			end := 0
			for ; end < len(dsn); end++ {
				if asciiSpace[dsn[end]] == 1 {
					break
				}
				if dsn[end] == '\\' {
					end++
					if end == len(dsn) {
						return nil, error_util.NewDsnParsingError(
							error_util.GetMessage("DsnParser.invalidBackslash", MaskSensitiveInfoFromDsn(dsn)))
					}
				}
			}
			val = strings.ReplaceAll(strings.ReplaceAll(dsn[:end], "\\\\", "\\"), "\\'", "'")
			if end == len(dsn) {
				dsn = ""
			} else {
				dsn = strings.TrimLeft(dsn[end+1:], " \t\n\r\v\f")
			}
		} else { // quoted string
			dsn = dsn[1:]
			end := 0
			for ; end < len(dsn); end++ {
				if dsn[end] == '\'' {
					break
				}
				if dsn[end] == '\\' {
					end++
				}
			}
			// A backslash as the final byte leaves end past the closing quote it was
			// escaping, so compare with >= to avoid slicing out of range below.
			if end >= len(dsn) {
				return nil, error_util.NewDsnParsingError(
					error_util.GetMessage("DsnParser.unterminatedQuotedString", MaskSensitiveInfoFromDsn(dsn)))
			}
			val = strings.ReplaceAll(strings.ReplaceAll(dsn[:end], "\\\\", "\\"), "\\'", "'")
			if end == len(dsn) {
				dsn = ""
			} else {
				dsn = strings.TrimLeft(dsn[end+1:], " \t\n\r\v\f")
			}
		}

		if k, ok := nameMap[key]; ok {
			key = k
		}

		if key == "" {
			return nil, error_util.NewDsnParsingError(
				error_util.GetMessage("DsnParser.invalidKeyValue", MaskSensitiveInfoFromDsn(dsn)))
		}

		properties.Put(key, val)
	}

	properties.Put(DRIVER_PROTOCOL.Name, PGX_DRIVER_PROTOCOL)

	return properties, nil
}

func parseMySqlDsn(dsn string) (*utils.RWMap[string, string], error) {
	properties := utils.NewRWMap[string, string]()
	dsn = strings.TrimSpace(dsn)

	if dsn == "" {
		properties.Put(DRIVER_PROTOCOL.Name, MYSQL_DRIVER_PROTOCOL)
		return properties, nil
	}

	dbSlash := findMySQLDatabaseSlash(dsn)
	if dbSlash < 0 {
		return nil, error_util.NewDsnParsingError(
			error_util.GetMessage("DsnParser.invalidDsn", MaskSensitiveInfoFromDsn(dsn)))
	}

	pathAndName := dsn[dbSlash:]
	params := ""
	if queryIdx := strings.Index(pathAndName, "?"); queryIdx >= 0 {
		params = pathAndName[queryIdx+1:]
		pathAndName = pathAndName[:queryIdx]
	}

	dbname, err := url.PathUnescape(pathAndName[1:])
	if err != nil {
		return nil, err
	}

	prefix := dsn[:dbSlash]
	user, passwd, netName, addr, err := parseMySQLPrefix(prefix)
	if err != nil {
		return nil, err
	}

	if user != "" {
		properties.Put(USER.Name, user)
	}
	if passwd != "" {
		properties.Put(PASSWORD.Name, passwd)
	}
	if netName != "" {
		properties.Put(NET_PROP_KEY, netName)
	}
	if addr != "" {
		host, port := splitMySQLAddr(addr)
		if host != "" {
			properties.Put(HOST.Name, host)
		}
		if port != "" {
			properties.Put(PORT.Name, port)
		}
	}
	if dbname != "" {
		properties.Put(DATABASE.Name, dbname)
	}
	if params != "" {
		if err := parseDSNParams(properties, params); err != nil {
			return nil, err
		}
	}

	properties.Put(DRIVER_PROTOCOL.Name, MYSQL_DRIVER_PROTOCOL)
	return properties, nil
}

func findMySQLDatabaseSlash(dsn string) int {
	if strings.HasPrefix(dsn, "/") {
		return 0
	}

	at := findMySQLCredentialsNetworkSplit(dsn)
	searchFrom := 0
	if at >= 0 {
		searchFrom = at + 1
	}

	rest := dsn[searchFrom:]
	if open := strings.Index(rest, "("); open >= 0 {
		closeRel := strings.Index(rest[open:], ")")
		if closeRel < 0 {
			return -1
		}
		slashIdx := open + closeRel + 1
		if slashIdx < len(rest) && rest[slashIdx] == '/' {
			return searchFrom + slashIdx
		}
	}

	if slashRel := strings.Index(rest, "/"); slashRel >= 0 {
		return searchFrom + slashRel
	}

	return -1
}

// findMySQLCredentialsNetworkSplit returns the '@' that separates credentials from the network section.
func findMySQLCredentialsNetworkSplit(dsn string) int {
	at := -1
	for _, marker := range []string{"@tcp(", "@unix(", "@udp("} {
		if idx := strings.LastIndex(dsn, marker); idx > at {
			at = idx
		}
	}
	if idx := strings.LastIndex(dsn, "@/"); idx > at {
		at = idx
	}
	return at
}

func parseMySQLPrefix(prefix string) (user, passwd, netName, addr string, err error) {
	if prefix == "" {
		return "", "", "", "", nil
	}

	at := findMySQLCredentialsNetworkSplit(prefix + "/")
	if at < 0 || at >= len(prefix) {
		// tcp(localhost)/db or unix(/tmp)/db without user.
		netName, addr, err = parseMySQLNetworkAddress(prefix)
		return "", "", netName, addr, err
	}

	credPart := prefix[:at]
	netPart := prefix[at+1:]
	if strings.HasPrefix(netPart, "/") {
		netPart = ""
	}

	if credPart != "" {
		if colon := strings.Index(credPart, ":"); colon >= 0 {
			user = credPart[:colon]
			passwd = credPart[colon+1:]
		} else {
			user = credPart
		}
	}

	netName, addr, err = parseMySQLNetworkAddress(netPart)
	return user, passwd, netName, addr, err
}

func parseMySQLNetworkAddress(netPart string) (netName, addr string, err error) {
	if netPart == "" {
		return "", "", nil
	}

	open := strings.Index(netPart, "(")
	if open < 0 {
		if slash := strings.Index(netPart, "/"); slash >= 0 {
			return netPart[:slash], "", nil
		}
		return netPart, "", nil
	}

	netName = netPart[:open]
	if !strings.HasSuffix(netPart, ")") {
		if strings.ContainsRune(netPart[open+1:], ')') {
			return "", "", error_util.NewDsnParsingError(
				error_util.GetMessage("DsnParser.invalidDsn", netPart))
		}
		return "", "", error_util.NewDsnParsingError(
			error_util.GetMessage("DsnParser.invalidDsn", netPart))
	}

	addr = netPart[open+1 : len(netPart)-1]
	return netName, addr, nil
}

func splitMySQLAddr(addr string) (host, port string) {
	if addr == "" {
		return "", ""
	}
	if strings.Contains(addr, ",") {
		parts := strings.Split(addr, ":")
		if len(parts) < 2 {
			return addr, ""
		}
		return strings.Join(parts[:len(parts)-1], ":"), parts[len(parts)-1]
	}
	h, p, err := net.SplitHostPort(addr)
	if err == nil {
		return strings.Trim(h, "[]"), p
	}
	parts := strings.SplitN(addr, ":", 2)
	if len(parts) == 2 {
		return strings.Trim(parts[0], "[]"), parts[1]
	}
	return addr, ""
}

func parseDSNParams(properties *utils.RWMap[string, string], params string) error {
	for _, v := range strings.Split(params, "&") {
		key, value, ok := strings.Cut(v, "=")
		if !ok {
			continue
		}

		propVal, err := url.QueryUnescape(value)
		if err != nil {
			return err
		}
		properties.Put(key, propVal)
	}
	return nil
}
