"""
프로세스 간 공유 데이터 모듈

multiprocessing.Manager를 사용하여 프로세스 간 안전한 데이터 공유를 제공합니다.

사용법:
    from src.core.shared_data import SharedData

    shared = SharedData()
    shared.put("key", "value")
    value = shared.get("key")
"""

import logging
import multiprocessing
import multiprocessing.managers
from typing import Any

logger = logging.getLogger(__name__)


class SharedData:
    """
    프로세스 간 공유 데이터 저장소.

    multiprocessing.Manager().dict()와 Lock을 사용하여
    여러 프로세스에서 안전하게 데이터를 읽고 쓸 수 있습니다.
    """

    def __init__(self, manager: multiprocessing.managers.SyncManager | None = None):
        """
        Args:
            manager: 외부에서 생성한 Manager. None이면 새로 생성합니다.
        """
        self._manager = manager or multiprocessing.Manager()
        self._data = self._manager.dict()
        self._lock = self._manager.Lock()

    def put(self, key: str, value: Any):
        """
        데이터를 저장합니다.

        Args:
            key: 키
            value: 값 (직렬화 가능해야 함)
        """
        try:
            with self._lock:
                self._data[key] = value
        except Exception:
            logger.exception(f"SharedData.put 실패: key={key}")

    def get(self, key: str, default: Any = None) -> Any:
        """
        데이터를 조회합니다.

        Args:
            key: 키
            default: 키가 없을 때 반환할 기본값

        Returns:
            저장된 값 또는 기본값
        """
        try:
            with self._lock:
                return self._data.get(key, default)
        except Exception:
            logger.exception(f"SharedData.get 실패: key={key}")
            return default

    def delete(self, key: str) -> bool:
        """
        데이터를 삭제합니다.

        Args:
            key: 삭제할 키

        Returns:
            삭제 성공 여부
        """
        try:
            with self._lock:
                if key in self._data:
                    del self._data[key]
                    return True
                return False
        except Exception:
            logger.exception(f"SharedData.delete 실패: key={key}")
            return False

    def keys(self) -> list[str]:
        """현재 저장된 모든 키 목록을 반환합니다."""
        try:
            with self._lock:
                return list(self._data.keys())
        except Exception:
            logger.exception("SharedData.keys 실패")
            return []

    def clear(self):
        """모든 데이터를 삭제합니다."""
        try:
            with self._lock:
                self._data.clear()
            logger.info("SharedData 초기화 완료")
        except Exception:
            logger.exception("SharedData.clear 실패")

    def to_dict(self) -> dict[str, Any]:
        """현재 데이터의 일반 dict 복사본을 반환합니다."""
        try:
            with self._lock:
                return dict(self._data)
        except Exception:
            logger.exception("SharedData.to_dict 실패")
            return {}

    def shutdown(self):
        """
        Manager 서버 프로세스를 안전하게 종료합니다.

        multiprocessing.Manager()는 내부적으로 별도 서버 프로세스를 생성합니다.
        메인 프로세스 종료 시 이 메서드를 호출하여 잔여 프로세스를 방지합니다.
        """
        try:
            if self._manager:
                self._manager.shutdown()
                self._manager = None
                logger.info("SharedData Manager 종료 완료")
        except Exception:
            logger.exception("SharedData.shutdown 실패")
