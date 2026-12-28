package compaction

import (
	"bytes"
	"cmp"
	"slices"

	"github.com/ssg2526/shunyaDB/config"
	"github.com/ssg2526/shunyaDB/internal/sstable"
)

type Plan struct {
	InputLevel     int
	OutputLevel    int
	InputFileNums  []uint64
	OutputFileNums []uint64
	DropTombstones bool
	TargetFileSize uint64
}

type LevelPicker struct {
	L0FileThreshold    int
	LnSizeThresholdMul int
	L0Size             int
}

type levelScore struct {
	level int
	score float64
}

func NewLevelPicker() *LevelPicker {
	return &LevelPicker{
		L0FileThreshold:    config.ShunyaConfigs.L0FileThreshold,
		LnSizeThresholdMul: config.ShunyaConfigs.LnSizeThresholdMultiplier,
		L0Size:             config.ShunyaConfigs.L0FileThreshold * config.ShunyaConfigs.SSTableFlushThresholdByte,
	}
}

func (lvlPicker *LevelPicker) Pick(levels [][]sstable.SSTableMeta, runningPlans []*Plan) *Plan {
	busy := make(map[uint64]struct{})
	for _, plan := range runningPlans {
		for _, inputFileNum := range plan.InputFileNums {
			busy[inputFileNum] = struct{}{}
		}
		for _, outputFileNum := range plan.OutputFileNums {
			busy[outputFileNum] = struct{}{}
		}
	}

	for _, lvlScore := range lvlPicker.scoreLevelsForPickerDesc(levels) {
		inputOverLapFiles, outputOverlapFiles := lvlPicker.findOverlappingFilesForInputAndTargetLevels(levels, lvlScore.level, lvlScore.level+1)
		if isLevelBusy(busy, inputOverLapFiles) || isLevelBusy(busy, outputOverlapFiles) {
			continue
		}
		return &Plan{
			InputLevel:     lvlScore.level,
			OutputLevel:    lvlScore.level + 1,
			DropTombstones: levelsBelowEmpty(levels, lvlScore.level+1),
			TargetFileSize: uint64(config.ShunyaConfigs.SSTableFlushThresholdByte),
			InputFileNums:  inputOverLapFiles,
			OutputFileNums: outputOverlapFiles,
		}
	}
	return nil
}

func (lvlPicker *LevelPicker) scoreLevelsForPickerDesc(levels [][]sstable.SSTableMeta) []levelScore {
	lastLevel := min(len(levels), config.ShunyaConfigs.MaxSSTLevel) - 1
	lvlScores := make([]levelScore, 0, lastLevel)
	for lvlIdx := 0; lvlIdx < lastLevel; lvlIdx++ {
		lvl := levels[lvlIdx]
		var score float64
		if lvlIdx == 0 {
			score = float64(len(lvl)) / float64(lvlPicker.L0FileThreshold)
		} else {
			lvlSize := 0
			for _, sstMeta := range lvl {
				lvlSize += int(sstMeta.SstSize)
			}
			score = float64(lvlSize) / float64(lvlPicker.levelThreshold(lvlIdx))
		}
		if score >= 1 {
			lvlScores = append(lvlScores, levelScore{level: lvlIdx, score: score})
		}
	}
	slices.SortFunc(lvlScores, func(a, b levelScore) int {
		if c := cmp.Compare(b.score, a.score); c != 0 {
			return c
		}
		return cmp.Compare(a.level, b.level)
	})
	return lvlScores
}

func isLevelBusy(busy map[uint64]struct{}, fileNums []uint64) bool {
	for _, fileNum := range fileNums {
		if _, ok := busy[fileNum]; ok {
			return true
		}
	}
	return false
}

func levelsBelowEmpty(levels [][]sstable.SSTableMeta, outputLevel int) bool {
	for _, level := range levels[outputLevel+1:] {
		if len(level) > 0 {
			return false
		}
	}
	return true
}

func (lvlPicker *LevelPicker) levelThreshold(level int) int {
	lvlThreshold := lvlPicker.L0Size
	for range level - 1 {
		lvlThreshold *= lvlPicker.LnSizeThresholdMul
	}
	return lvlThreshold
}

func (lvlPicker *LevelPicker) findOverlappingFilesForInputAndTargetLevels(levels [][]sstable.SSTableMeta, inputLevel int, outputLevel int) ([]uint64, []uint64) {
	inputResult := make([]uint64, 0)
	outputResult := make([]uint64, 0)

	inputlvl := levels[inputLevel]
	outputLvl := levels[outputLevel]
	inputResult = append(inputResult, inputlvl[0].SstFileNum)

	if inputLevel == 0 {
		sstMeta := inputlvl[0]
		minKey := sstMeta.MinKey
		maxKey := sstMeta.MaxKey
		found := make([]bool, len(inputlvl))
		for i := 0; i < len(inputlvl); i++ {
			for j := i + 1; j < len(inputlvl); j++ {
				if bytes.Compare(inputlvl[i].MinKey, inputlvl[j].MaxKey) <= 0 && bytes.Compare(inputlvl[i].MaxKey, inputlvl[j].MinKey) >= 0 {
					found[i] = true
					found[j] = true
					if bytes.Compare(inputlvl[i].MinKey, minKey) < 0 {
						minKey = inputlvl[i].MinKey
					}
					if bytes.Compare(inputlvl[j].MinKey, minKey) < 0 {
						minKey = inputlvl[j].MinKey
					}
					if bytes.Compare(inputlvl[i].MaxKey, maxKey) > 0 {
						maxKey = inputlvl[i].MaxKey
					}
					if bytes.Compare(inputlvl[j].MaxKey, maxKey) > 0 {
						maxKey = inputlvl[j].MaxKey
					}
				}
			}
		}

		for i, fnd := range found {
			if fnd && i != 0 {
				inputResult = append(inputResult, inputlvl[i].SstFileNum)
			}
		}

		for _, sstMetaOutput := range outputLvl {
			if bytes.Compare(sstMetaOutput.MinKey, maxKey) <= 0 && bytes.Compare(sstMetaOutput.MaxKey, minKey) >= 0 {
				outputResult = append(outputResult, sstMetaOutput.SstFileNum)
			}
		}
	} else {
		inputSstMeta := inputlvl[0]
		for _, sstMetaOutput := range outputLvl {
			if bytes.Compare(sstMetaOutput.MinKey, inputSstMeta.MaxKey) <= 0 && bytes.Compare(sstMetaOutput.MaxKey, inputSstMeta.MinKey) >= 0 {
				outputResult = append(outputResult, sstMetaOutput.SstFileNum)
			}
		}
	}

	return inputResult, outputResult
}
