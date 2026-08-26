package domain

import (
	"context"
	"time"
)

type BatchStatus string

const (
	StatusAccepted      BatchStatus = "ACCEPTED"
	StatusSplitPending  BatchStatus = "SPLIT_PENDING"
	StatusTesting       BatchStatus = "TESTING"
	StatusEvaluating    BatchStatus = "EVALUATING"
	StatusRetestPending BatchStatus = "RETEST_PENDING"
	StatusQuarantined   BatchStatus = "QUARANTINED"
	StatusReleased      BatchStatus = "RELEASED"
	StatusReturned      BatchStatus = "RETURNED"
)

func (s BatchStatus) Locked() bool {
	return s == StatusQuarantined || s == StatusReleased || s == StatusReturned
}

type Clock interface {
	Now() time.Time
}

type IDGenerator interface {
	NewID(prefix string) string
}

type SourceInfo struct {
	SourceLotID string    `json:"source_lot_id"`
	MaterialID  string    `json:"material_id"`
	HarvestAt   time.Time `json:"harvest_at"`
}

type TreatmentStep struct {
	Ordinal      int               `json:"ordinal"`
	Treatment    string            `json:"treatment"`
	Parameters   map[string]string `json:"parameters"`
	PerformedAt  time.Time         `json:"performed_at"`
	PreviousStep int               `json:"previous_step"`
}

type TestPlanItem struct {
	TestCode    string `json:"test_code"`
	ReplicateNo int    `json:"replicate_no"`
	AttemptNo   int    `json:"attempt_no"`
}

type Batch struct {
	ID                  string
	Source              SourceInfo
	MaterialType        string
	AcceptedAt          time.Time
	RuleVersion         string
	RuleHash            string
	Status              BatchStatus
	Revision            uint64
	LockEpoch           uint64
	TestingDeadline     time.Time
	TreatmentSteps      []TreatmentStep
	ExpectedTestPlan    []TestPlanItem
	InitialSamplingTask string
}

type SamplePurpose string

const (
	SampleRoot     SamplePurpose = "ROOT"
	SamplePrimary  SamplePurpose = "PRIMARY"
	SampleWorking  SamplePurpose = "WORKING"
	SampleParallel SamplePurpose = "PARALLEL"
	SampleRetain   SamplePurpose = "RETAIN"
	SampleRetest   SamplePurpose = "RETEST"
	SampleConfirm  SamplePurpose = "CONFIRMATION"
)

type Sample struct {
	Barcode        string
	BatchID        string
	ParentBarcode  string
	Purpose        SamplePurpose
	SamplingTaskID string
	AttemptNo      int
	CreatedEventID string
	Valid          bool
}

type SamplingTaskStatus string

const (
	SamplingTaskOpen      SamplingTaskStatus = "OPEN"
	SamplingTaskClaimed   SamplingTaskStatus = "CLAIMED"
	SamplingTaskCompleted SamplingTaskStatus = "COMPLETED"
)

type SamplingTask struct {
	ID                string
	BatchID           string
	ParentBarcode     string
	TargetPurposes    []SamplePurpose
	Status            SamplingTaskStatus
	LeaseHolder       string
	LeaseUntil        time.Time
	AttemptCount      int
	CompletionKey     string
	CompletedBarcodes []string
	LastError         string
	Revision          uint64
}

type InstrumentEventStatus string

const (
	InstrumentEventAccepted           InstrumentEventStatus = "accepted"
	InstrumentEventDuplicate          InstrumentEventStatus = "duplicate"
	InstrumentEventPendingAssociation InstrumentEventStatus = "pending_association"
	InstrumentEventConflict           InstrumentEventStatus = "conflict"
	InstrumentEventInvalid            InstrumentEventStatus = "invalid"
)

type ErrorClass string

const (
	ErrorNone               ErrorClass = ""
	ErrorInvalidPayload     ErrorClass = "invalid_payload"
	ErrorUnknownUnit        ErrorClass = "unknown_unit"
	ErrorPhysicalRange      ErrorClass = "physical_range"
	ErrorMissingAssociation ErrorClass = "missing_association"
	ErrorNaturalKeyConflict ErrorClass = "natural_key_conflict"
)

type InstrumentEvent struct {
	SourceEventID string
	Instrument    string
	RunID         string
	SampleBarcode string
	TestCode      string
	ReplicateNo   int
	AttemptNo     int
	RawPayload    string
	ReceivedAt    time.Time
	Status        InstrumentEventStatus
	ErrorClass    ErrorClass
	RetryCount    int
	CorrectionOf  string
}

type QualityFlag string

const (
	QualityOK          QualityFlag = "OK"
	QualityRecoverable QualityFlag = "RECOVERABLE_EXCEPTION"
	QualityHardFail    QualityFlag = "HARD_FAIL"
)

type ContaminationLevel string

const (
	ContaminationNone      ContaminationLevel = "NONE"
	ContaminationSuspected ContaminationLevel = "SUSPECTED"
	ContaminationConfirmed ContaminationLevel = "CONFIRMED"
)

type NormalizedResult struct {
	SampleBarcode      string
	BatchID            string
	TestCode           string
	ReplicateNo        int
	AttemptNo          int
	Value              float64
	Unit               string
	QualityFlag        QualityFlag
	ContaminationLevel ContaminationLevel
	NaturalKey         string
	SourceEventID      string
}

type ThresholdRule struct {
	Min          float64
	Max          float64
	CriticalLow  float64
	CriticalHigh float64
	Retestable   bool
}

type UnitRule struct {
	Canonical   string
	Convertible []string
}

type RuleSet struct {
	Version       string
	PublishedAt   time.Time
	EffectiveAt   time.Time
	Published     bool
	RequiredTests []string
	Units         map[string]UnitRule
	Thresholds    map[string]ThresholdRule
	ParallelDelta map[string]float64
	RetestLimit   int
	TimeoutPolicy string
	ContentHash   string
}

type DecisionRecord struct {
	BatchID          string
	InputSummary     string
	Completeness     map[string]bool
	FailureReasons   []string
	FromStatus       BatchStatus
	ToStatus         BatchStatus
	BatchRevision    uint64
	LockEpoch        uint64
	TriggerEventID   string
	RuleVersion      string
	RuleHash         string
	RetestNeeded     bool
	ContaminationHit bool
}

type RetestCase struct {
	ID                    string
	BatchID               string
	Reason                string
	DerivedSampleBarcode  string
	ConfirmationTestCodes []string
	RemainingAttempts     int
	ClosedEventID         string
}

type QuarantineCase struct {
	ID                   string
	BatchID              string
	Reason               string
	RequiredRevision     uint64
	DispositionRecord    string
	ConfirmationEventIDs []string
	ClosedEventID        string
}

type DomainEvent struct {
	ID           string
	BatchID      string
	Sequence     uint64
	Type         string
	FromStatus   BatchStatus
	ToStatus     BatchStatus
	RuleHash     string
	TriggerID    string
	Source       string
	OccurredAt   time.Time
	PreviousHash string
	Hash         string
}

type InboxRecord struct {
	EventID     string
	Status      InstrumentEventStatus
	AvailableAt time.Time
	RetryCount  int
	LastError   string
}

type OutboxRecord struct {
	ID             string
	BatchID        string
	EventSequence  uint64
	Notification   string
	IdempotencyKey string
	AttemptCount   int
	NextAttemptAt  time.Time
	LastError      string
	DeliveredAt    time.Time
}

type BatchRepository interface {
	SaveBatch(context.Context, Batch) error
	FindBatch(context.Context, string) (Batch, bool, error)
}

type EventStore interface {
	AppendDomainEvent(context.Context, DomainEvent) (DomainEvent, error)
	EventsForBatch(context.Context, string) ([]DomainEvent, error)
}
