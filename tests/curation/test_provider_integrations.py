"""Adapter-boundary tests for optional curation providers.

These exercise the concrete provider adapters, rather than the fake-provider
pipeline tests in :mod:`tests.curation.test_providers`.  They never construct a
real model or let a provider contact the network.
"""

from __future__ import annotations

import sys
from contextlib import nullcontext
from types import ModuleType, SimpleNamespace

import pytest

from filecluster.curation.exceptions import ProviderUnavailableError
from filecluster.curation.providers.base import OcrAggregates
from filecluster.curation.providers.ocr import RapidOcrProvider
from filecluster.curation.providers.semantic import (
    PromptBank,
    SigLipSemanticProvider,
)

pytestmark = pytest.mark.provider


class _Inputs(dict):
    def __init__(self, values, events):
        super().__init__(values)
        self._events = events

    def to(self, device):
        self._events.append(("inputs.to", device))
        return self


class _Similarity:
    def __init__(self, rows, events):
        self._rows = rows
        self._events = events

    def cpu(self):
        self._events.append(("similarity.cpu",))
        return self

    def tolist(self):
        return [[0.1, 0.3, 0.7, 0.9] for _ in range(self._rows)]


class _Features:
    def __init__(self, rows, kind, events):
        self.rows = rows
        self.kind = kind
        self._events = events

    def norm(self, *, dim, keepdim):
        self._events.append((f"{self.kind}.norm", dim, keepdim))
        return self

    def __truediv__(self, other):
        return self

    @property
    def T(self):
        self._events.append((f"{self.kind}.T",))
        return self

    def __matmul__(self, prompt_embeddings):
        assert self.kind == "image"
        assert prompt_embeddings.kind == "text"
        self._events.append(("image.matmul", self.rows))
        return _Similarity(self.rows, self._events)


class _Model:
    def __init__(self, events):
        self._events = events

    def eval(self):
        self._events.append(("model.eval",))
        return self

    def to(self, device):
        self._events.append(("model.to", device))
        return self

    def get_text_features(self, **inputs):
        self._events.append(("model.text", tuple(inputs["text"])))
        return _Features(len(inputs["text"]), "text", self._events)

    def get_image_features(self, **inputs):
        self._events.append(("model.image", len(inputs["images"])))
        return _Features(len(inputs["images"]), "image", self._events)


class _Processor:
    def __init__(self, events):
        self._events = events

    def __call__(self, **kwargs):
        self._events.append(
            (
                "processor",
                tuple(kwargs.get("images", ())),
                tuple(kwargs.get("text", ())),
                kwargs.get("padding"),
                kwargs["return_tensors"],
            )
        )
        return _Inputs(kwargs, self._events)


def _successful_loader(value, events, event_name):
    def load(model_id, *, revision):
        events.append((event_name, model_id, revision))
        return value

    return load


def _install_siglip_runtime(monkeypatch, events, model_loader, processor_loader):
    torch = ModuleType("torch")
    torch.device = lambda name: f"fake:{name}"
    torch.no_grad = nullcontext
    torch.cuda = SimpleNamespace(is_available=lambda: False)
    torch.backends = SimpleNamespace(mps=SimpleNamespace(is_available=lambda: False))
    transformers = ModuleType("transformers")
    transformers.AutoModel = SimpleNamespace(from_pretrained=model_loader)
    transformers.AutoProcessor = SimpleNamespace(from_pretrained=processor_loader)

    monkeypatch.setitem(sys.modules, "torch", torch)
    monkeypatch.setitem(sys.modules, "transformers", transformers)


def test_rapidocr_adapter_loads_once_and_aggregates_engine_results(monkeypatch):
    """Map RapidOCR's tuple protocol to privacy-preserving aggregates only."""
    rapidocr = pytest.importorskip("rapidocr_onnxruntime")
    import numpy as np

    calls = []
    result = [
        (
            [(0, 0), (10, 0), (10, 4), (0, 4)],
            "receipt",
            0.9,
        ),
        (
            [(0, 0), (5, 0), (0, 4)],
            123,
            0.6,
        ),
    ]

    class Engine:
        def __call__(self, image):
            calls.append(image)
            return result, 0.01

    def create_engine():
        calls.append("loaded")
        return Engine()

    monkeypatch.setattr(rapidocr, "RapidOCR", create_engine)
    provider = RapidOcrProvider()

    assert calls == []

    aggregates = provider.analyze(np.zeros((20, 10, 3), dtype="uint8"))
    second = provider.analyze(np.zeros((10, 10, 3), dtype="uint8"))

    assert aggregates == OcrAggregates(
        blocks=2,
        lines=2,
        characters=10,
        mean_confidence=0.75,
        text_area_fraction=0.25,
    )
    assert second.blocks == 2
    assert calls.count("loaded") == 1


def test_rapidocr_adapter_translates_engine_errors(monkeypatch):
    """Keep a backend execution error out of the provider contract."""
    rapidocr = pytest.importorskip("rapidocr_onnxruntime")
    import numpy as np

    class BrokenEngine:
        def __call__(self, image):
            raise RuntimeError("corrupt OCR session")

    monkeypatch.setattr(rapidocr, "RapidOCR", BrokenEngine)
    provider = RapidOcrProvider()

    with pytest.raises(ProviderUnavailableError, match="OCR backend failed") as exc:
        provider.analyze(np.zeros((1, 1, 3), dtype="uint8"))

    assert isinstance(exc.value.__cause__, RuntimeError)


def test_siglip_adapter_preprocesses_batches_on_the_resolved_device(monkeypatch):
    """Exercise the concrete lazy-loading adapter with deterministic runtimes."""
    import filecluster.curation.providers.semantic as semantic

    events = []
    model = _Model(events)
    processor = _Processor(events)
    monkeypatch.setattr(semantic, "semantic_extra_available", lambda: True)
    _install_siglip_runtime(
        monkeypatch,
        events,
        _successful_loader(model, events, "model.load"),
        _successful_loader(processor, events, "processor.load"),
    )
    bank = PromptBank(
        version=7,
        prompts={
            "portrait": ("a portrait", "a person"),
            "document": ("a document", "a receipt"),
        },
    )
    provider = SigLipSemanticProvider(
        model_id="local-test-model",
        revision="pinned-test-revision",
        batch_size=2,
        prompt_bank=bank,
    )

    assert events == []
    assert provider.classify([]) == []
    assert events == []

    predictions = provider.classify([object(), object(), object()])

    assert [prediction.scores for prediction in predictions] == [
        {"document": 0.6, "portrait": 0.9},
    ] * 3
    assert events[:4] == [
        ("model.load", "local-test-model", "pinned-test-revision"),
        ("processor.load", "local-test-model", "pinned-test-revision"),
        ("model.eval",),
        ("model.to", "fake:cpu"),
    ]
    processor_calls = [event for event in events if event[0] == "processor"]
    assert processor_calls[0] == (
        "processor",
        (),
        ("a document", "a receipt", "a portrait", "a person"),
        "max_length",
        "pt",
    )
    assert [len(call[1]) for call in processor_calls[1:]] == [2, 1]
    assert [call[2:] for call in processor_calls[1:]] == [
        (
            (),
            None,
            "pt",
        )
    ] * 2
    assert [event for event in events if event[0] == "inputs.to"] == [
        ("inputs.to", "fake:cpu"),
        ("inputs.to", "fake:cpu"),
        ("inputs.to", "fake:cpu"),
    ]


def test_siglip_adapter_translates_model_loading_errors(monkeypatch):
    """Surface a failed model load as a provider-level availability error."""
    import filecluster.curation.providers.semantic as semantic

    def fail_model_load(model_id, *, revision):
        raise OSError("weights are unavailable")

    monkeypatch.setattr(semantic, "semantic_extra_available", lambda: True)
    _install_siglip_runtime(monkeypatch, [], fail_model_load, object)
    provider = SigLipSemanticProvider(prompt_bank=PromptBank(1, {"portrait": ("p",)}))

    with pytest.raises(ProviderUnavailableError, match="Could not load") as exc:
        provider.classify([object()])

    assert isinstance(exc.value.__cause__, OSError)
