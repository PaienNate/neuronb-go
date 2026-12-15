package mqttv2

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	nb "github.com/PaienNate/neuronb-go"
)

const (
	tmplMaxDepth         = 32
	tmplTimeFormatMaxLen = 64
)

type tmplKind int

const (
	tmplKindData tmplKind = iota
	tmplKindTag
)

type varKind int

const (
	varApp varKind = iota
	varDevice
	varGroup
	varSubTopic
	varTimestamp
	varTimeRFC3339
	varTimeUTC
	varTimeLocal
	varTimeUnix
	varTimeFormat
	varProperties
	varProperty
	varTags
	varTagsKV
	varTagsItem
	varTag
)

type tagAttr int

const (
	tagAttrNone tagAttr = iota
	tagAttrName
	tagAttrValue
	tagAttrTimestamp
	tagAttrSourceTimestamp
	tagAttrServerTimestamp
	tagAttrQuality
	tagAttrDescription
	tagAttrUnit
	tagAttrError
	tagAttrType
)

type timeSrc int

const (
	timeSrcGroup timeSrc = iota
	timeSrcTag
	timeSrcNamedTag
)

type tmplVar struct {
	kind    varKind
	attr    tagAttr
	arg     string // format for varTimeFormat, property key for varProperty, tag name for varTagsItem
	timeSrc timeSrc
	timeRef string // tag name for timeSrcNamedTag
}

type strSeg struct {
	isVar bool
	text  string
	v     tmplVar
}

type strTmpl struct {
	segs []strSeg
}

type nodeKind int

const (
	nodeLiteral nodeKind = iota
	nodeVar
	nodeStr
	nodeObject
	nodeArray
)

type objField struct {
	key   strTmpl
	value *tmplNode
}

type tmplNode struct {
	kind    nodeKind
	literal any
	v       tmplVar
	str     strTmpl
	fields  []objField
	items   []*tmplNode
}

// compiledTemplate mirrors Neuron's mqtt_v2_tmpl_t in plugins/mqtt_v2/mqtt_v2_template.c.
type compiledTemplate struct {
	kind         tmplKind
	root         *tmplNode
	reportsError bool
}

// orderedField and orderedObject preserve JSON template key order during marshaling.
type orderedField struct {
	key string
	val any
}

type orderedObject []orderedField

func (o orderedObject) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for idx, f := range o {
		if idx > 0 {
			buf.WriteByte(',')
		}
		kb, err := json.Marshal(f.key)
		if err != nil {
			return nil, err
		}
		vb, err := json.Marshal(f.val)
		if err != nil {
			return nil, err
		}
		buf.Write(kb)
		buf.WriteByte(':')
		buf.Write(vb)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// Metadata alias tables mirroring plugins/mqtt_v2/mqtt_v2_template.c.
var (
	qualityMetas         = []string{"quality", "q"}
	timestampMetas       = []string{"timestamp", "sourceTimestamp", "sourcetimestamp", "source_timestamp", "time", "t", "serverTimestamp", "servertimestamp", "server_timestamp"}
	sourceTimestampMetas = []string{"sourceTimestamp", "sourcetimestamp", "source_timestamp"}
	serverTimestampMetas = []string{"serverTimestamp", "servertimestamp", "server_timestamp"}
	descriptionMetas     = []string{"description", "desc"}
	unitMetas            = []string{"unit"}
	typeMetas            = []string{"type"}
)

var tagAttrNames = map[string]tagAttr{
	"name":            tagAttrName,
	"value":           tagAttrValue,
	"timestamp":       tagAttrTimestamp,
	"sourceTimestamp": tagAttrSourceTimestamp,
	"serverTimestamp": tagAttrServerTimestamp,
	"quality":         tagAttrQuality,
	"description":     tagAttrDescription,
	"unit":            tagAttrUnit,
	"error":           tagAttrError,
	"type":            tagAttrType,
}

var plainVarNames = map[string]varKind{
	"app":          varApp,
	"device":       varDevice,
	"node":         varDevice, // ergonomic alias compatible with MQTT v1
	"group":        varGroup,
	"sub_topic":    varSubTopic,
	"timestamp":    varTimestamp,
	"TIME_RFC3339": varTimeRFC3339,
	"TIME_UTC":     varTimeUTC,
	"TIME_LOCAL":   varTimeLocal,
	"TIME_UNIX":    varTimeUnix,
	"properties":   varProperties,
	"tags":         varTags,
	"tags_kv":      varTagsKV,
}

var timeFuncNames = map[string]varKind{
	"TIME_RFC3339": varTimeRFC3339,
	"TIME_UTC":     varTimeUTC,
	"TIME_LOCAL":   varTimeLocal,
	"TIME_UNIX":    varTimeUnix,
}

func isTimestampAttr(a tagAttr) bool {
	return a == tagAttrTimestamp || a == tagAttrSourceTimestamp || a == tagAttrServerTimestamp
}

// quoteBareVars wraps unquoted ${...} template placeholders in JSON double quotes,
// matching Neuron's quote_bare_vars() (e.g. {"value": ${tag.value}}).
func quoteBareVars(text string) string {
	var out strings.Builder
	out.Grow(len(text) + 16)
	inStr := false
	for i := 0; i < len(text); i++ {
		ch := text[i]
		if inStr {
			out.WriteByte(ch)
			if ch == '\\' && i+1 < len(text) {
				i++
				out.WriteByte(text[i])
			} else if ch == '"' {
				inStr = false
			}
			continue
		}
		if ch == '"' {
			inStr = true
			out.WriteByte(ch)
			continue
		}
		if ch == '$' && i+1 < len(text) && text[i+1] == '{' {
			endRel := strings.IndexByte(text[i+2:], '}')
			if endRel >= 0 {
				end := i + 2 + endRel
				out.WriteByte('"')
				out.WriteString(text[i : end+1])
				out.WriteByte('"')
				i = end
				continue
			}
		}
		out.WriteByte(ch)
	}
	return out.String()
}

func compileTemplate(text string, kind tmplKind) (*compiledTemplate, error) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return nil, errors.New("template cannot be empty")
	}
	quoted := quoteBareVars(trimmed)
	dec := json.NewDecoder(strings.NewReader(quoted))
	dec.UseNumber()

	root, err := decodeCompileNode(dec, kind, 1)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("unexpected trailing tokens in JSON template")
	}

	return &compiledTemplate{
		kind:         kind,
		root:         root,
		reportsError: kind == tmplKindTag && nodeReportsError(root),
	}, nil
}

func decodeCompileNode(dec *json.Decoder, kind tmplKind, depth int) (*tmplNode, error) {
	if depth > tmplMaxDepth {
		return nil, errors.New("template nesting is too deep")
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("invalid JSON template: %w", err)
	}
	return compileFromToken(dec, tok, kind, depth)
}

func compileFromToken(dec *json.Decoder, tok json.Token, kind tmplKind, depth int) (*tmplNode, error) {
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			var fields []objField
			for dec.More() {
				kTok, err := dec.Token()
				if err != nil {
					return nil, fmt.Errorf("invalid JSON object key: %w", err)
				}
				keyStr, ok := kTok.(string)
				if !ok {
					return nil, errors.New("JSON object key must be a string")
				}
				compiledKey, err := compileStr(keyStr, kind)
				if err != nil {
					return nil, err
				}
				valNode, err := decodeCompileNode(dec, kind, depth+1)
				if err != nil {
					return nil, err
				}
				fields = append(fields, objField{key: compiledKey, value: valNode})
			}
			// consume closing '}'
			if _, err := dec.Token(); err != nil {
				return nil, fmt.Errorf("unterminated JSON object: %w", err)
			}
			return &tmplNode{kind: nodeObject, fields: fields}, nil

		case '[':
			var items []*tmplNode
			for dec.More() {
				item, err := decodeCompileNode(dec, kind, depth+1)
				if err != nil {
					return nil, err
				}
				items = append(items, item)
			}
			// consume closing ']'
			if _, err := dec.Token(); err != nil {
				return nil, fmt.Errorf("unterminated JSON array: %w", err)
			}
			return &tmplNode{kind: nodeArray, items: items}, nil
		default:
			return nil, fmt.Errorf("unexpected JSON delimiter %q", string(t))
		}

	case string:
		st, err := compileStr(t, kind)
		if err != nil {
			return nil, err
		}
		hasVar := false
		for _, seg := range st.segs {
			if seg.isVar {
				hasVar = true
				break
			}
		}
		if len(st.segs) == 1 && st.segs[0].isVar {
			return &tmplNode{kind: nodeVar, v: st.segs[0].v}, nil
		}
		if hasVar {
			return &tmplNode{kind: nodeStr, str: st}, nil
		}
		return &tmplNode{kind: nodeLiteral, literal: t}, nil

	default:
		// json.Number, bool, nil
		return &tmplNode{kind: nodeLiteral, literal: t}, nil
	}
}

func compileStr(text string, kind tmplKind) (strTmpl, error) {
	var st strTmpl
	p := text
	for len(p) > 0 {
		start := strings.Index(p, "${")
		if start < 0 {
			st.segs = append(st.segs, strSeg{text: p})
			break
		}
		if start > 0 {
			st.segs = append(st.segs, strSeg{text: p[:start]})
		}
		rest := p[start+2:]
		end := strings.IndexByte(rest, '}')
		if end < 0 {
			return strTmpl{}, fmt.Errorf("unterminated variable in %q", text)
		}
		name := strings.TrimSpace(rest[:end])
		v, err := parseVar(name, kind)
		if err != nil {
			return strTmpl{}, err
		}
		st.segs = append(st.segs, strSeg{isVar: true, v: v})
		p = rest[end+1:]
	}
	return st, nil
}

func parseTimeExpr(origin, expr string, v *tmplVar) error {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return fmt.Errorf("empty time argument `${%s}`", origin)
	}
	if expr == "timestamp" {
		v.timeSrc = timeSrcGroup
		return nil
	}
	if strings.HasPrefix(expr, "tag.") {
		attr, ok := tagAttrNames[expr[len("tag."):]]
		if !ok || !isTimestampAttr(attr) {
			return fmt.Errorf("`${%s}` is not a timestamp", origin)
		}
		v.attr = attr
		v.timeSrc = timeSrcTag
		return nil
	}
	if strings.HasPrefix(expr, "tags[") {
		closeIdx := strings.LastIndexByte(expr, ']')
		if closeIdx <= len("tags[") || closeIdx+2 >= len(expr) || expr[closeIdx+1] != '.' {
			return fmt.Errorf("`${%s}` is not a timestamp", origin)
		}
		attr, ok := tagAttrNames[expr[closeIdx+2:]]
		if !ok || !isTimestampAttr(attr) {
			return fmt.Errorf("`${%s}` is not a timestamp", origin)
		}
		v.attr = attr
		v.timeSrc = timeSrcNamedTag
		v.timeRef = expr[len("tags["):closeIdx]
		return nil
	}
	return fmt.Errorf("unknown time argument `${%s}`", origin)
}

func parseTimeCall(name string) (tmplVar, error) {
	openIdx := strings.IndexByte(name, '(')
	if openIdx < 0 || !strings.HasSuffix(name, ")") || strings.IndexByte(name[openIdx+1:], '(') >= 0 {
		return tmplVar{}, fmt.Errorf("invalid time function `${%s}`", name)
	}
	fnPart := name[:openIdx]
	argPart := name[openIdx+1 : len(name)-1]

	var v tmplVar
	if strings.HasPrefix(fnPart, "TIME:") {
		fmtStr := fnPart[len("TIME:"):]
		if len(fmtStr) == 0 || len(fmtStr) > tmplTimeFormatMaxLen {
			return tmplVar{}, fmt.Errorf("invalid time format `${%s}`", name)
		}
		v.kind = varTimeFormat
		v.arg = fmtStr
	} else if fk, ok := timeFuncNames[fnPart]; ok {
		v.kind = fk
	} else {
		return tmplVar{}, fmt.Errorf("unknown variable `${%s}`", name)
	}

	if err := parseTimeExpr(name, argPart, &v); err != nil {
		return tmplVar{}, err
	}
	return v, nil
}

func parseVar(name string, kind tmplKind) (tmplVar, error) {
	var v tmplVar
	var err error

	switch {
	case strings.HasPrefix(name, "TIME") && strings.ContainsRune(name, '('):
		v, err = parseTimeCall(name)
		if err != nil {
			return tmplVar{}, err
		}
	case isPlainVar(name):
		v.kind = plainVarNames[name]
	case strings.HasPrefix(name, "TIME:"):
		fmtStr := name[len("TIME:"):]
		if len(fmtStr) == 0 || len(fmtStr) > tmplTimeFormatMaxLen {
			return tmplVar{}, fmt.Errorf("invalid time format `${%s}`", name)
		}
		v.kind = varTimeFormat
		v.arg = fmtStr
	case strings.HasPrefix(name, "properties[") && strings.HasSuffix(name, "]"):
		key := name[len("properties[") : len(name)-1]
		if key == "" {
			return tmplVar{}, fmt.Errorf("empty property key in `${%s}`", name)
		}
		v.kind = varProperty
		v.arg = key
	case strings.HasPrefix(name, "tags["):
		closeIdx := strings.LastIndexByte(name, ']')
		if closeIdx <= len("tags[") {
			return tmplVar{}, fmt.Errorf("invalid tag reference `${%s}`", name)
		}
		v.kind = varTagsItem
		v.attr = tagAttrNone
		v.arg = name[len("tags["):closeIdx]
		suffix := name[closeIdx+1:]
		if suffix != "" {
			if !strings.HasPrefix(suffix, ".") {
				return tmplVar{}, fmt.Errorf("unknown tag attribute in `${%s}`", name)
			}
			attr, ok := tagAttrNames[suffix[1:]]
			if !ok {
				return tmplVar{}, fmt.Errorf("unknown tag attribute in `${%s}`", name)
			}
			v.attr = attr
		}
	case strings.HasPrefix(name, "tag."):
		attr, ok := tagAttrNames[name[len("tag."):]]
		if !ok {
			return tmplVar{}, fmt.Errorf("unknown tag attribute in `${%s}`", name)
		}
		v.kind = varTag
		v.attr = attr
	default:
		return tmplVar{}, fmt.Errorf("unknown variable `${%s}`", name)
	}

	if kind == tmplKindData && (v.kind == varTag || v.timeSrc == timeSrcTag) {
		return tmplVar{}, fmt.Errorf("`${%s}` can only be used in the tag template", name)
	}
	if kind == tmplKindTag && (v.kind == varTags || v.kind == varTagsKV || v.kind == varTagsItem || v.timeSrc == timeSrcNamedTag) {
		return tmplVar{}, fmt.Errorf("`${%s}` cannot be used in the tag template", name)
	}
	return v, nil
}

func isPlainVar(name string) bool {
	_, ok := plainVarNames[name]
	return ok
}

func varIsTagError(v tmplVar) bool {
	return v.kind == varTag && v.attr == tagAttrError
}

func strReportsError(st strTmpl) bool {
	for _, seg := range st.segs {
		if seg.isVar && varIsTagError(seg.v) {
			return true
		}
	}
	return false
}

func nodeReportsError(n *tmplNode) bool {
	if n == nil {
		return false
	}
	switch n.kind {
	case nodeVar:
		return varIsTagError(n.v)
	case nodeStr:
		return strReportsError(n.str)
	case nodeObject:
		for _, f := range n.fields {
			if strReportsError(f.key) || nodeReportsError(f.value) {
				return true
			}
		}
	case nodeArray:
		for _, item := range n.items {
			if nodeReportsError(item) {
				return true
			}
		}
	}
	return false
}

// --- Runtime Rendering ---

type tagSample struct {
	name    string
	value   any
	hasErr  bool
	errCode int
	metas   map[string]any
}

type renderContext struct {
	app        string
	device     string
	group      string
	subTopic   string
	timestamp  int64 // milliseconds since Unix epoch
	properties map[string]any
	tags       []tagSample
	tagByName  map[string]*tagSample
	tagTmpl    *compiledTemplate
	uploadErr  bool
}

func buildTagSamples(frame nb.DataFrame, sub nb.Subscription) ([]tagSample, map[string]*tagSample) {
	mergedVals := make(map[string]any, len(frame.Values))
	for k, v := range frame.Values {
		mergedVals[k] = v
	}
	if sub.Params != nil {
		for k, v := range sub.Params.StaticTags {
			mergedVals[k] = v
		}
	}

	valKeys := make([]string, 0, len(mergedVals))
	for k := range mergedVals {
		valKeys = append(valKeys, k)
	}
	sort.Strings(valKeys)

	errKeys := make([]string, 0, len(frame.Errors))
	for k := range frame.Errors {
		if _, exists := mergedVals[k]; !exists {
			errKeys = append(errKeys, k)
		}
	}
	sort.Strings(errKeys)

	samples := make([]tagSample, 0, len(valKeys)+len(errKeys))
	for _, k := range valKeys {
		v := mergedVals[k]
		isErr := false
		errCode := 0
		switch fv := v.(type) {
		case float64:
			if math.IsNaN(fv) {
				isErr = true
			}
		case float32:
			if math.IsNaN(float64(fv)) {
				isErr = true
			}
		}
		var metas map[string]any
		if frame.Metas != nil {
			metas = frame.Metas[k]
		}
		samples = append(samples, tagSample{
			name:    k,
			value:   v,
			hasErr:  isErr,
			errCode: errCode,
			metas:   metas,
		})
	}
	for _, k := range errKeys {
		var metas map[string]any
		if frame.Metas != nil {
			metas = frame.Metas[k]
		}
		samples = append(samples, tagSample{
			name:    k,
			hasErr:  true,
			errCode: frame.Errors[k],
			metas:   metas,
		})
	}

	byName := make(map[string]*tagSample, len(samples))
	for idx := range samples {
		byName[samples[idx].name] = &samples[idx]
	}
	return samples, byName
}

func (rc *renderContext) reportableTagCount() int {
	if rc.uploadErr {
		return len(rc.tags)
	}
	n := 0
	for i := range rc.tags {
		if !rc.tags[i].hasErr {
			n++
		}
	}
	return n
}

func renderCompiledPayload(dataTmpl, tagTmpl *compiledTemplate, appName, subTopic string, props map[string]any, frame nb.DataFrame, sub nb.Subscription) ([]byte, error) {
	if dataTmpl == nil || tagTmpl == nil {
		return nil, errors.New("mqtt-v2 templates are not compiled")
	}
	samples, byName := buildTagSamples(frame, sub)

	ts := frame.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}

	rc := &renderContext{
		app:        appName,
		device:     frame.Source,
		group:      frame.Group,
		subTopic:   subTopic,
		timestamp:  ts.UnixMilli(),
		properties: props,
		tags:       samples,
		tagByName:  byName,
		tagTmpl:    tagTmpl,
		uploadErr:  tagTmpl.reportsError,
	}

	if rc.reportableTagCount() == 0 {
		return nil, nb.ErrSkipPublish
	}

	val, ok := rc.renderNode(dataTmpl.root, nil)
	if !ok {
		return nil, nb.ErrSkipPublish
	}
	return json.Marshal(val)
}

func lookupMeta(metas map[string]any, aliases []string) (any, bool) {
	if len(metas) == 0 {
		return nil, false
	}
	for _, alias := range aliases {
		if v, ok := metas[alias]; ok && v != nil {
			return v, true
		}
		for mk, mv := range metas {
			if mv != nil && strings.EqualFold(mk, alias) {
				return mv, true
			}
		}
	}
	return nil, false
}

func toInt64Millis(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case uint64:
		return int64(x), true
	case uint:
		return int64(x), true
	case uint32:
		return int64(x), true
	case float64:
		if !math.IsNaN(x) && !math.IsInf(x, 0) {
			return int64(x), true
		}
	case float32:
		if !math.IsNaN(float64(x)) && !math.IsInf(float64(x), 0) {
			return int64(x), true
		}
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n, true
		}
		if f, err := x.Float64(); err == nil {
			return int64(f), true
		}
	case time.Time:
		return x.UnixMilli(), true
	case string:
		if n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64); err == nil {
			return n, true
		}
	}
	return 0, false
}

func neuronTypeName(v any) string {
	switch v.(type) {
	case bool:
		return "BOOL"
	case int8:
		return "INT8"
	case uint8:
		return "UINT8"
	case int16:
		return "INT16"
	case uint16:
		return "UINT16"
	case int32:
		return "INT32"
	case uint32:
		return "UINT32"
	case int64, int:
		return "INT64"
	case uint64, uint:
		return "UINT64"
	case float32:
		return "FLOAT"
	case float64:
		return "DOUBLE"
	case json.Number:
		if _, err := v.(json.Number).Int64(); err == nil {
			return "INT64"
		}
		return "DOUBLE"
	case string:
		return "STRING"
	case []byte:
		return "BYTES"
	case map[string]any, []any:
		return "JSON"
	default:
		if v == nil {
			return ""
		}
		return fmt.Sprintf("%T", v)
	}
}

func (rc *renderContext) renderTagAttr(tag *tagSample, attr tagAttr) (any, bool) {
	if tag == nil {
		return nil, false
	}
	switch attr {
	case tagAttrNone:
		if rc.tagTmpl == nil {
			return nil, false
		}
		return rc.renderNode(rc.tagTmpl.root, tag)
	case tagAttrName:
		return tag.name, true
	case tagAttrValue:
		if tag.hasErr {
			return nil, false
		}
		return tag.value, true
	case tagAttrError:
		if !tag.hasErr {
			return nil, false
		}
		return tag.errCode, true
	case tagAttrQuality:
		return lookupMeta(tag.metas, qualityMetas)
	case tagAttrTimestamp:
		return lookupMeta(tag.metas, timestampMetas)
	case tagAttrSourceTimestamp:
		return lookupMeta(tag.metas, sourceTimestampMetas)
	case tagAttrServerTimestamp:
		return lookupMeta(tag.metas, serverTimestampMetas)
	case tagAttrDescription:
		v, ok := lookupMeta(tag.metas, descriptionMetas)
		if !ok {
			return nil, false
		}
		if s, isStr := v.(string); isStr && s == "" {
			return nil, false
		}
		return v, true
	case tagAttrUnit:
		v, ok := lookupMeta(tag.metas, unitMetas)
		if !ok {
			return nil, false
		}
		if s, isStr := v.(string); isStr && s == "" {
			return nil, false
		}
		return v, true
	case tagAttrType:
		if v, ok := lookupMeta(tag.metas, typeMetas); ok {
			if s, isStr := v.(string); isStr && s != "" {
				return strings.TrimPrefix(s, "NEU_TYPE_"), true
			}
			return v, true
		}
		if tag.hasErr {
			return "ERROR", true
		}
		name := neuronTypeName(tag.value)
		if name == "" {
			return nil, false
		}
		return name, true
	}
	return nil, false
}

func (rc *renderContext) renderTag(tag *tagSample, attr tagAttr) (any, bool) {
	if tag == nil {
		return nil, false
	}
	if tag.hasErr && !rc.uploadErr {
		return nil, false
	}
	return rc.renderTagAttr(tag, attr)
}

func (rc *renderContext) renderTags(asKV bool) any {
	if asKV {
		out := make(orderedObject, 0, len(rc.tags))
		for i := range rc.tags {
			tag := &rc.tags[i]
			val, ok := rc.renderTag(tag, tagAttrNone)
			if !ok {
				continue
			}
			out = append(out, orderedField{key: tag.name, val: val})
		}
		return out
	}
	out := make([]any, 0, len(rc.tags))
	for i := range rc.tags {
		tag := &rc.tags[i]
		val, ok := rc.renderTag(tag, tagAttrNone)
		if !ok {
			continue
		}
		out = append(out, val)
	}
	return out
}

func (rc *renderContext) resolveTagTimestamp(tag *tagSample, attr tagAttr) (int64, bool) {
	if tag == nil {
		return 0, false
	}
	var aliases []string
	switch attr {
	case tagAttrTimestamp:
		aliases = timestampMetas
	case tagAttrSourceTimestamp:
		aliases = sourceTimestampMetas
	case tagAttrServerTimestamp:
		aliases = serverTimestampMetas
	default:
		return 0, false
	}
	raw, ok := lookupMeta(tag.metas, aliases)
	if !ok {
		return 0, false
	}
	return toInt64Millis(raw)
}

func (rc *renderContext) resolveTime(v tmplVar, curTag *tagSample) (int64, bool) {
	switch v.timeSrc {
	case timeSrcGroup:
		return rc.timestamp, true
	case timeSrcTag:
		return rc.resolveTagTimestamp(curTag, v.attr)
	case timeSrcNamedTag:
		t, ok := rc.tagByName[v.timeRef]
		if !ok {
			return 0, false
		}
		return rc.resolveTagTimestamp(t, v.attr)
	}
	return 0, false
}

func formatTimeVar(kind varKind, format string, tsMs int64) any {
	sec := tsMs / 1000
	ms := tsMs % 1000
	if ms < 0 {
		sec--
		ms += 1000
	}
	t := time.Unix(sec, ms*int64(time.Millisecond))

	switch kind {
	case varTimeUTC:
		return t.UTC().Format("2006-01-02T15:04:05.000Z")
	case varTimeRFC3339:
		return t.Local().Format("2006-01-02T15:04:05.000-07:00")
	case varTimeLocal:
		return t.Local().Format("2006-01-02 15:04:05.000")
	case varTimeUnix:
		return tsMs / 1000
	case varTimeFormat:
		return formatStrftime(t.Local(), format)
	default:
		return ""
	}
}

// formatStrftime formats a time.Time using C strftime(3) specifiers, matching
// Neuron's ${TIME:<strftime format>} without CGO.
func formatStrftime(t time.Time, layout string) string {
	var b strings.Builder
	b.Grow(len(layout) + 16)
	for i := 0; i < len(layout); i++ {
		if layout[i] != '%' || i+1 >= len(layout) {
			b.WriteByte(layout[i])
			continue
		}
		i++
		switch layout[i] {
		case '%':
			b.WriteByte('%')
		case 'Y':
			b.WriteString(fmt.Sprintf("%04d", t.Year()))
		case 'y':
			b.WriteString(fmt.Sprintf("%02d", t.Year()%100))
		case 'm':
			b.WriteString(fmt.Sprintf("%02d", int(t.Month())))
		case 'd':
			b.WriteString(fmt.Sprintf("%02d", t.Day()))
		case 'e':
			b.WriteString(fmt.Sprintf("%2d", t.Day()))
		case 'H':
			b.WriteString(fmt.Sprintf("%02d", t.Hour()))
		case 'I':
			h := t.Hour() % 12
			if h == 0 {
				h = 12
			}
			b.WriteString(fmt.Sprintf("%02d", h))
		case 'M':
			b.WriteString(fmt.Sprintf("%02d", t.Minute()))
		case 'S':
			b.WriteString(fmt.Sprintf("%02d", t.Second()))
		case 'p':
			if t.Hour() < 12 {
				b.WriteString("AM")
			} else {
				b.WriteString("PM")
			}
		case 'P':
			if t.Hour() < 12 {
				b.WriteString("am")
			} else {
				b.WriteString("pm")
			}
		case 'z':
			b.WriteString(t.Format("-0700"))
		case 'Z':
			b.WriteString(t.Format("MST"))
		case 'a':
			b.WriteString(t.Format("Mon"))
		case 'A':
			b.WriteString(t.Format("Monday"))
		case 'b', 'h':
			b.WriteString(t.Format("Jan"))
		case 'B':
			b.WriteString(t.Format("January"))
		case 'j':
			b.WriteString(fmt.Sprintf("%03d", t.YearDay()))
		case 'w':
			b.WriteString(strconv.Itoa(int(t.Weekday())))
		case 'u':
			wd := int(t.Weekday())
			if wd == 0 {
				wd = 7
			}
			b.WriteString(strconv.Itoa(wd))
		case 'F':
			b.WriteString(t.Format("2006-01-02"))
		case 'T':
			b.WriteString(t.Format("15:04:05"))
		case 'R':
			b.WriteString(t.Format("15:04"))
		case 'D':
			b.WriteString(t.Format("01/02/06"))
		case 's':
			b.WriteString(strconv.FormatInt(t.Unix(), 10))
		case 'c':
			b.WriteString(t.Format(time.ANSIC))
		case 'x':
			b.WriteString(t.Format("01/02/06"))
		case 'X':
			b.WriteString(t.Format("15:04:05"))
		case 'n':
			b.WriteByte('\n')
		case 't':
			b.WriteByte('\t')
		case 'L':
			b.WriteString(fmt.Sprintf("%03d", t.Nanosecond()/1e6))
		case 'f':
			b.WriteString(fmt.Sprintf("%06d", t.Nanosecond()/1e3))
		default:
			b.WriteByte('%')
			b.WriteByte(layout[i])
		}
	}
	return b.String()
}

func (rc *renderContext) renderVar(v tmplVar, curTag *tagSample) (any, bool) {
	switch v.kind {
	case varApp:
		if rc.app == "" {
			return nil, false
		}
		return rc.app, true
	case varDevice:
		if rc.device == "" {
			return nil, false
		}
		return rc.device, true
	case varGroup:
		if rc.group == "" {
			return nil, false
		}
		return rc.group, true
	case varSubTopic:
		if rc.subTopic == "" {
			return nil, false
		}
		return rc.subTopic, true
	case varTimestamp:
		return rc.timestamp, true
	case varTimeRFC3339, varTimeUTC, varTimeLocal, varTimeUnix, varTimeFormat:
		ts, ok := rc.resolveTime(v, curTag)
		if !ok {
			return nil, false
		}
		return formatTimeVar(v.kind, v.arg, ts), true
	case varProperties:
		if len(rc.properties) == 0 {
			return nil, false
		}
		keys := make([]string, 0, len(rc.properties))
		for k := range rc.properties {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make(orderedObject, 0, len(keys))
		for _, k := range keys {
			out = append(out, orderedField{key: k, val: rc.properties[k]})
		}
		return out, true
	case varProperty:
		if len(rc.properties) == 0 {
			return nil, false
		}
		val, ok := rc.properties[v.arg]
		if !ok || val == nil {
			return nil, false
		}
		return val, true
	case varTags:
		return rc.renderTags(false), true
	case varTagsKV:
		return rc.renderTags(true), true
	case varTagsItem:
		t, ok := rc.tagByName[v.arg]
		if !ok {
			return nil, false
		}
		return rc.renderTag(t, v.attr)
	case varTag:
		return rc.renderTagAttr(curTag, v.attr)
	}
	return nil, false
}

func valueToText(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

func (rc *renderContext) renderStr(st strTmpl, curTag *tagSample) (string, bool) {
	if len(st.segs) == 1 && st.segs[0].isVar {
		val, ok := rc.renderVar(st.segs[0].v, curTag)
		if !ok {
			return "", false
		}
		return valueToText(val), true
	}
	var b strings.Builder
	for _, seg := range st.segs {
		if !seg.isVar {
			b.WriteString(seg.text)
			continue
		}
		if val, ok := rc.renderVar(seg.v, curTag); ok {
			b.WriteString(valueToText(val))
		}
	}
	return b.String(), true
}

func (rc *renderContext) renderNode(n *tmplNode, curTag *tagSample) (any, bool) {
	if n == nil {
		return nil, false
	}
	switch n.kind {
	case nodeLiteral:
		return n.literal, true
	case nodeVar:
		return rc.renderVar(n.v, curTag)
	case nodeStr:
		s, ok := rc.renderStr(n.str, curTag)
		if !ok {
			return nil, false
		}
		return s, true
	case nodeObject:
		out := make(orderedObject, 0, len(n.fields))
		for _, f := range n.fields {
			k, ok := rc.renderStr(f.key, curTag)
			if !ok || k == "" {
				continue
			}
			v, ok := rc.renderNode(f.value, curTag)
			if !ok {
				continue
			}
			out = append(out, orderedField{key: k, val: v})
		}
		return out, true
	case nodeArray:
		out := make([]any, 0, len(n.items))
		for _, item := range n.items {
			v, ok := rc.renderNode(item, curTag)
			if !ok {
				out = append(out, nil)
			} else {
				out = append(out, v)
			}
		}
		return out, true
	}
	return nil, false
}
