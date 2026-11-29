"""JSON/XML content negotiation and employee document encoding."""

import json
import math
import re
from xml.etree import ElementTree as XML

from .http import HTTPError, Response, encode_json


JSON = "application/json"
XML_TYPE = "application/xml"
MEDIA_TYPES = (JSON, XML_TYPE, "text/xml")
XML_NAME = re.compile(r"[a-zA-Z_][a-zA-Z0-9_.-]*")
INVALID_XML_TEXT = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")


def negotiate(accept_values):
    if not accept_values:
        return JSON
    candidates = []
    for index, media_type in enumerate(MEDIA_TYPES):
        matches = []
        for order, item in enumerate(",".join(accept_values).lower().split(",")):
            pattern, *parameters = item.strip().split(";")
            pattern = pattern.strip()
            if pattern not in ("*/*", media_type.split("/")[0] + "/*", media_type):
                continue
            weight = 1.0
            for parameter in parameters:
                name, _, value = parameter.strip().partition("=")
                if name.strip() == "q":
                    try:
                        weight = float(value)
                    except ValueError:
                        weight = 0.0
            specificity = 2 - pattern.count("*")
            matches.append((specificity, -order, weight))
        if matches:
            specificity, order, weight = max(matches)
            if 0 < weight <= 1:
                candidates.append((weight, specificity, order, -index, media_type))
    if not candidates:
        raise HTTPError(406, "Accept must allow JSON or XML")
    return max(candidates)[-1]


def validate(value, depth=0):
    if depth > 32:
        raise ValueError("Document exceeds the maximum nesting depth of 32")
    if isinstance(value, dict):
        for key, child in value.items():
            validate(key, depth + 1)
            validate(child, depth + 1)
    elif isinstance(value, list):
        for child in value:
            validate(child, depth + 1)
    elif isinstance(value, str) and INVALID_XML_TEXT.search(value):
        raise ValueError("Document contains an invalid XML character")
    elif isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Document numbers must be finite")


def json_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate document field")
    return result


def read_xml(element, depth=0):
    if depth > 32:
        raise ValueError("Document exceeds the maximum nesting depth of 32")
    kind = element.get("type")
    content = element.text or ""
    if kind == "array":
        return [read_xml(child, depth + 1) for child in element]
    if kind == "object" or (kind is None and len(element)):
        pairs = [(child.get("name", child.tag), read_xml(child, depth + 1)) for child in element]
        return json_object(pairs)
    if len(element):
        raise ValueError("A scalar XML field cannot have children")
    if kind == "null":
        return None
    if kind in ("boolean", "integer", "number"):
        value = json.loads(content)
        expected = {"boolean": (bool,), "integer": (int,), "number": (int, float)}
        if type(value) not in expected[kind]:
            raise ValueError("Invalid typed XML value")
        return value
    if kind not in ("string", None):
        raise ValueError("Unknown XML field type")
    return content


def decode_employee(content_type, body):
    media_type = content_type.partition(";")[0].strip().lower()
    if media_type not in MEDIA_TYPES:
        raise HTTPError(415, "Content-Type must be application/json or application/xml")
    try:
        document = body.decode("utf-8-sig")
        if media_type == JSON:
            value = json.loads(document, object_pairs_hook=json_object)
        else:
            if "<!DOCTYPE" in document or "<!ENTITY" in document:
                raise ValueError("XML declarations for DTDs and entities are unsupported")
            root = XML.fromstring(document)
            if root.tag != "employee":
                raise ValueError("XML root must be employee")
            value = json_object([
                (child.get("name", child.tag), read_xml(child, 1)) for child in root
            ])
        if not isinstance(value, dict) or not value:
            raise ValueError("An employee must be a non-empty object")
        validate(value)
        return value
    except (ValueError, XML.ParseError, RecursionError) as error:
        raise HTTPError(400, "Invalid employee document") from error


def append_xml(element, value, item_name="item"):
    if isinstance(value, dict):
        element.set("type", "object")
        for name, child_value in value.items():
            if XML_NAME.fullmatch(name) and name != "field":
                child = XML.SubElement(element, name)
            else:
                child = XML.SubElement(element, "field", name=name)
            append_xml(child, child_value, {"changes": "change"}.get(name, "item"))
    elif isinstance(value, list):
        element.set("type", "array")
        for child_value in value:
            append_xml(XML.SubElement(element, item_name), child_value)
    elif isinstance(value, str):
        element.set("type", "string")
        element.text = value
    else:
        kinds = {type(None): "null", bool: "boolean", int: "integer", float: "number"}
        element.set("type", kinds[type(value)])
        if value is not None:
            element.text = encode_json(value).decode()


def representation(status, media_type, root, value, **headers):
    if media_type == JSON:
        body = encode_json(value)
    else:
        element = XML.Element(root)
        append_xml(element, value, "employee")
        body = XML.tostring(element, encoding="utf-8", xml_declaration=True).replace(b"\r", b"&#13;")
    return Response(status, body, {"Content-Type": media_type + "; charset=utf-8", "Vary": "Accept", **headers})
